package middleware

import (
	"errors"
	"fmt"
	"strings"
	"sync"

	amqp "github.com/rabbitmq/amqp091-go"
)

type consumer struct {
	channel     *amqp.Channel
	queueName   string // cola a consumir (en exchange, la cola exclusiva)
	consumerTag string // para Cancel en StopConsuming
	callback    Callback
}

type multiMiddleware struct {
	connection  *amqp.Connection
	consumers   []*consumer
	sendChannel *amqp.Channel
	sendMutex   sync.Mutex // serializa Publish/SendToQueue: varios workers publican a la vez
	prefetch    int
	consuming   bool
	stopped     bool
	mutex       sync.Mutex
}

type Callback func(msg Message, ack func(), nack func())

// colas y exchanges durables y mensajes persistentes: si se reinicia rabbit no se pierde nada
const durable = true

type ExchangeKind int

const (
	Direct ExchangeKind = iota
	Fanout
	Topic
)

func (k ExchangeKind) amqpKind() string {
	switch k {
	case Fanout:
		return amqp.ExchangeFanout
	case Topic:
		return amqp.ExchangeTopic
	default:
		return amqp.ExchangeDirect
	}
}

// toMiddlewareError traduce un error de amqp al error de middleware que corresponde.
func (middleware *multiMiddleware) toMiddlewareError(err error) error {
	if err == nil {
		return nil
	}
	if middleware.connection.IsClosed() {
		return fmt.Errorf("%w: %v", ErrMessageMiddlewareDisconnected, err)
	}
	return fmt.Errorf("%w: %v", ErrMessageMiddlewareMessage, err)
}

// con confirms el canal de envio queda en modo confirm: rabbit avisa cuando cada mensaje ya quedo
// guardado en su cola, y Publish espera ese aviso
func newMultiRabbitMiddleware(connection *amqp.Connection, channel *amqp.Channel, prefetch int, confirms bool) (*multiMiddleware, error) {
	if confirms {
		if err := channel.Confirm(false); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrMessageMiddlewareChannel, err)
		}
	}
	return &multiMiddleware{connection: connection, sendChannel: channel, prefetch: prefetch, consuming: false, stopped: false}, nil
}

func (middleware *multiMiddleware) AddInputQueue(queueName string, callback Callback) error {
	if middleware.consuming {
		return ErrMessageMiddlewareConsuming
	}

	channel, err := middleware.connection.Channel()
	if err != nil {
		return fmt.Errorf("%w: %v", ErrMessageMiddlewareChannel, err)
	}
	if _, err := channel.QueueDeclare(queueName, durable, false, false, false, nil); err != nil {
		return errors.Join(middleware.toMiddlewareError(err), channel.Close())
	}
	if err := channel.Qos(middleware.prefetch, 0, false); err != nil {
		return errors.Join(middleware.toMiddlewareError(err), channel.Close())
	}

	middleware.consumers = append(middleware.consumers, &consumer{
		channel:     channel,
		queueName:   queueName,
		consumerTag: queueName,
		callback:    callback,
	})
	return nil
}

func (middleware *multiMiddleware) AddInputExchange(exchangeName string, kind ExchangeKind, keys []string, callback Callback) error {
	if middleware.consuming {
		return ErrMessageMiddlewareConsuming
	}

	if len(keys) == 0 {
		return ErrMessageMiddlewareEmptyKeys
	}

	channel, err := middleware.connection.Channel()
	if err != nil {
		return fmt.Errorf("%w: %v", ErrMessageMiddlewareChannel, err)
	}

	err = channel.ExchangeDeclare(exchangeName, kind.amqpKind(), durable, false, false, false, nil)
	if err != nil {
		return errors.Join(middleware.toMiddlewareError(err), channel.Close())
	}
	queue, err := channel.QueueDeclare(queueName(exchangeName, keys), durable, false, false, false, nil)
	if err != nil {
		return errors.Join(middleware.toMiddlewareError(err), channel.Close())
	}
	if err := channel.Qos(middleware.prefetch, 0, false); err != nil {
		return errors.Join(middleware.toMiddlewareError(err), channel.Close())
	}
	for _, key := range keys {
		if err := channel.QueueBind(queue.Name, key, exchangeName, false, nil); err != nil {
			return errors.Join(middleware.toMiddlewareError(err), channel.Close())
		}
	}

	middleware.consumers = append(middleware.consumers, &consumer{
		channel:     channel,
		queueName:   queue.Name,
		consumerTag: exchangeName,
		callback:    callback,
	})
	return nil
}

func (middleware *multiMiddleware) AddOutputQueue(name string) error {
	if middleware.consuming {
		return ErrMessageMiddlewareConsuming
	}
	_, err := middleware.sendChannel.QueueDeclare(name, durable, false, false, false, nil)
	return middleware.toMiddlewareError(err)
}

// AddOutputExchange declara el exchange y, por cada key, la cola del que la consume (con el mismo nombre
// y parametros que en AddInputExchange) bindeada a esa key. Si se publica antes de que el consumidor
// arranque y declare su cola, rabbit tira el mensaje por no tener a donde rutearlo y igual lo confirma.
// Declarar una cola que ya existe con los mismos parametros no hace nada, da igual quien arranca primero
func (middleware *multiMiddleware) AddOutputExchange(name string, kind ExchangeKind, keys []string) error {
	if middleware.consuming {
		return ErrMessageMiddlewareConsuming
	}
	if err := middleware.sendChannel.ExchangeDeclare(name, kind.amqpKind(), durable, false, false, false, nil); err != nil {
		return middleware.toMiddlewareError(err)
	}
	for _, key := range keys {
		queue, err := middleware.sendChannel.QueueDeclare(queueName(name, []string{key}), durable, false, false, false, nil)
		if err != nil {
			return middleware.toMiddlewareError(err)
		}
		if err := middleware.sendChannel.QueueBind(queue.Name, key, name, false, nil); err != nil {
			return middleware.toMiddlewareError(err)
		}
	}
	return nil
}

// queueName es el nombre de la cola de un consumidor de exchange: exchange.keys, se ve asi en la UI de rabbit.
// La usan el que consume y el que publica, tiene que dar lo mismo en los dos lados
func queueName(exchange string, keys []string) string {
	return exchange + "." + strings.Join(keys, ",")
}

func (middleware *multiMiddleware) SendToQueue(name string, msg Message) error {
	if middleware.connection.IsClosed() || middleware.sendChannel.IsClosed() {
		return ErrMessageMiddlewareDisconnected
	}
	middleware.sendMutex.Lock()
	confirm, err := middleware.sendChannel.PublishWithDeferredConfirm("", name, false, false, amqp.Publishing{
		DeliveryMode: amqp.Persistent,
		ContentType:  "text/plain",
		Body:         []byte(msg.Body),
	})
	middleware.sendMutex.Unlock()
	if err != nil {
		return middleware.toMiddlewareError(err)
	}
	return waitConfirms([]*amqp.DeferredConfirmation{confirm})
}

func (middleware *multiMiddleware) Publish(exchange string, keys []string, msg Message) error {
	if middleware.connection.IsClosed() || middleware.sendChannel.IsClosed() {
		return ErrMessageMiddlewareDisconnected
	}
	// se publica con el mutex y se espera la confirmacion afuera, asi los workers que publican a la vez
	// no se esperan entre ellos
	middleware.sendMutex.Lock()
	var errs error
	confirms := make([]*amqp.DeferredConfirmation, 0, len(keys))
	for _, key := range keys {
		confirm, err := middleware.sendChannel.PublishWithDeferredConfirm(exchange, key, false, false, amqp.Publishing{
			DeliveryMode: amqp.Persistent,
			ContentType:  "text/plain",
			Body:         []byte(msg.Body),
		})
		if err != nil {
			errs = errors.Join(errs, fmt.Errorf("%w: exchange=%q key=%q: %v", ErrMessageMiddlewarePublish, exchange, key, err))
			continue
		}
		confirms = append(confirms, confirm)
	}
	middleware.sendMutex.Unlock()
	if errs != nil {
		return errs
	}
	return waitConfirms(confirms)
}

// waitConfirms espera a que rabbit confirme cada mensaje. Sin esto Publish vuelve con el mensaje en el
// buffer del socket: si el nodo se cae ahi, ya lo anoto en el wal como procesado y el mensaje se pierde.
// Recien con la confirmacion la responsabilidad pasa a rabbit
func waitConfirms(confirms []*amqp.DeferredConfirmation) error {
	for _, confirm := range confirms {
		if confirm == nil {
			continue // el canal no esta en modo confirm (SkipConfirms)
		}
		if !confirm.Wait() { // false si rabbit lo rechazo o si se cayo el canal antes de confirmar
			return fmt.Errorf("%w: rabbit did not confirm the message", ErrMessageMiddlewarePublish)
		}
	}
	return nil
}

type pendingDelivery struct {
	delivery amqp.Delivery
	callback Callback
}

type activeConsumer struct {
	consumer   *consumer
	deliveries <-chan amqp.Delivery
}

func (middleware *multiMiddleware) StartConsuming() error {
	middleware.mutex.Lock()

	if middleware.stopped {
		middleware.stopped = false
		middleware.mutex.Unlock()
		return nil
	}
	if middleware.consuming {
		middleware.mutex.Unlock()
		return ErrMessageMiddlewareConsuming
	}

	consumers := middleware.consumers // ya nadie puede appendear

	activeConsumers, err := middleware.startConsumers(consumers)
	if err != nil {
		middleware.mutex.Unlock()
		return err
	}
	middleware.consuming = true
	middleware.mutex.Unlock()

	inbox := make(chan pendingDelivery)
	var wg sync.WaitGroup
	wg.Add(len(activeConsumers)) // voy a esperar a N goroutines
	for _, anActiveConsumer := range activeConsumers {
		go func(anActiveConsumer activeConsumer) {
			defer wg.Done()
			for delivery := range anActiveConsumer.deliveries { // se cierra con Cancel o caída
				inbox <- pendingDelivery{delivery: delivery, callback: anActiveConsumer.consumer.callback}
			}
		}(anActiveConsumer)
	}
	go func() { wg.Wait(); close(inbox) }() // cierra merged cuando salieron TODOS

	// DISPATCHER ==> este goroutine (bloquea, un callback a la vez)
	for pending := range inbox {
		pending.callback(
			Message{Body: string(pending.delivery.Body)},
			func() { pending.delivery.Ack(false) },
			func() { pending.delivery.Nack(false, false) },
		)
	}

	// el loop terminó, a propósito o caída?
	middleware.mutex.Lock()
	stopped := middleware.stopped
	middleware.consuming = false
	middleware.stopped = false
	middleware.mutex.Unlock()
	if stopped {
		return nil
	}
	return ErrMessageMiddlewareDisconnected
}

func (middleware *multiMiddleware) startConsumers(consumers []*consumer) ([]activeConsumer, error) {
	var activeConsumers []activeConsumer
	for _, c := range consumers {
		deliveries, err := c.channel.Consume(c.queueName, c.consumerTag, false, false, false, false, nil)
		if err != nil {
			for _, a := range activeConsumers {
				a.consumer.channel.Cancel(a.consumer.consumerTag, false)
			}
			return nil, middleware.toMiddlewareError(err)
		}
		activeConsumers = append(activeConsumers, activeConsumer{consumer: c, deliveries: deliveries})
	}
	return activeConsumers, nil
}

func (middleware *multiMiddleware) StopConsuming() error {
	middleware.mutex.Lock()
	middleware.stopped = true
	if !middleware.consuming {
		middleware.mutex.Unlock()
		return nil
	}
	consumers := middleware.consumers
	middleware.mutex.Unlock()

	var errs error
	for _, c := range consumers {
		if err := c.channel.Cancel(c.consumerTag, false); err != nil {
			errs = errors.Join(errs, middleware.toMiddlewareError(err))
		}
	}
	return errs
}

func (middleware *multiMiddleware) Close() error {
	_ = middleware.StopConsuming()

	var errs error
	for _, c := range middleware.consumers {
		if err := c.channel.Close(); err != nil && !errors.Is(err, amqp.ErrClosed) {
			errs = errors.Join(errs, err)
		}
	}
	if err := middleware.sendChannel.Close(); err != nil && !errors.Is(err, amqp.ErrClosed) {
		errs = errors.Join(errs, err)
	}
	if !middleware.connection.IsClosed() {
		if err := middleware.connection.Close(); err != nil {
			errs = errors.Join(errs, err)
		}
	}
	if errs != nil {
		return errors.Join(ErrMessageMiddlewareClose, errs)
	}
	return nil
}
