package middleware

import (
	"errors"
	"fmt"
	"sync"

	amqp "github.com/rabbitmq/amqp091-go"
)

// rabbitMQChannel agrupa la conexión, el canal y el estado de consumo que
// comparten la cola y el exchange.
type rabbitMQChannel struct {
	connection *amqp.Connection
	channel    *amqp.Channel
	mutex       sync.Mutex
	consumerTag string // "" cuando no se está consumiendo
}

// toMiddlewareError traduce un error de amqp al error de middleware que corresponde.
func (r *rabbitMQChannel) toMiddlewareError(err error) error {
	if err == nil {
		return nil
	}
	if r.connection.IsClosed() {
		return fmt.Errorf("%w: %v", ErrMessageMiddlewareDisconnected, err)
	}
	return fmt.Errorf("%w: %v", ErrMessageMiddlewareMessage, err)
}

func (r *rabbitMQChannel) publish(exchange string, routingKey string, body string) error {
	if r.connection.IsClosed() || r.channel.IsClosed() {
		return ErrMessageMiddlewareDisconnected
	}
	err := r.channel.Publish(exchange, routingKey, false, false, amqp.Publishing{
		DeliveryMode: amqp.Transient,
		ContentType:  "text/plain",
		Body:         []byte(body),
	})
	return r.toMiddlewareError(err)
}

// startConsuming recorre el channel de deliveries que devuelve Consume y llama al callback por cada
// mensaje. El loop termina cuando la libreria cierra ese channel: al cancelar el consumidor
// (stopConsuming), si se cae el canal o la conexion, o si el callback entra en panic.
func (r *rabbitMQChannel) startConsuming(queueName string, callbackFunc func(msg Message, ack func(), nack func())) error {
	r.mutex.Lock()
	if r.consumerTag != "" {
		r.mutex.Unlock()
		return fmt.Errorf("%w: already consuming", ErrMessageMiddlewareMessage)
	}
	if r.connection.IsClosed() {
		r.mutex.Unlock()
		return ErrMessageMiddlewareDisconnected
	}
	deliveries, err := r.channel.Consume(queueName, queueName, false, false, false, false, nil)
	if err != nil {
		r.mutex.Unlock()
		return r.toMiddlewareError(err)
	}
	r.consumerTag = queueName
	r.mutex.Unlock()

	// Si el callback hace panic, se detiene el consumidor antes de descartar
	defer func() {
		if p := recover(); p != nil {
			_ = r.stopConsuming()
			panic(p)
		}
	}()

	for delivery := range deliveries {
		callbackFunc(
			Message{Body: string(delivery.Body)},
			func() { _ = delivery.Ack(false) },
			func() { _ = delivery.Nack(false, false) },
		)
	}

	r.mutex.Lock()
	wasConsuming := r.consumerTag != ""
	r.consumerTag = ""
	r.mutex.Unlock()
	if wasConsuming {
		return ErrMessageMiddlewareDisconnected
	}
	return nil
}

/*
channel.Consume(
	queueName, // nombre cola
	queueName, //el tag
	false, //autoAck (El ack lo manda el callback a mano)
	false, //exclusive (Otros consumidores pueden usar la misma cola)
	false, //noLocal (rabbitMQ no lo soporta, siempre va en false)
	false, //noWait (espera la confirmación del broker)
	nil //args
	)
*/

func (r *rabbitMQChannel) stopConsuming() error {
	r.mutex.Lock()
	consumerTag := r.consumerTag
	r.consumerTag = ""
	r.mutex.Unlock()
	if consumerTag == "" {
		return nil
	}
	if err := r.channel.Cancel(consumerTag, false); err != nil {
		return fmt.Errorf("%w: %v", ErrMessageMiddlewareDisconnected, err)
	}
	return nil
}

// close cierra el canal y la conexión por separado: aunque falle el cierre
// del canal, la conexión se cierra igual. Cerrar algo que ya estaba cerrado
// (por ejemplo, tras una desconexión) no se considera un error.
func (r *rabbitMQChannel) close() error {
	_ = r.stopConsuming()
	channelErr := r.channel.Close()
	var connectionErr error
	if !r.connection.IsClosed() {
		connectionErr = r.connection.Close()
	}
	if errors.Is(connectionErr, amqp.ErrClosed) {
		connectionErr = nil
	}
	if channelErr != nil || connectionErr != nil {
		return errors.Join(ErrMessageMiddlewareClose, channelErr, connectionErr)
	}
	return nil
}
