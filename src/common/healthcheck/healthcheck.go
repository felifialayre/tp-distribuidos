package healthcheck

import (
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"time"
)

// Port es el puerto udp donde cada nodo contesta los pings del monitor
const Port = 9000

const network = "udp"

const (
	ping = "ping"
	pong = "pong"
)

// Start levanta en una goroutine el que contesta los pings del monitor. Va al principio del main
// de cada nodo: mientras el proceso este vivo contesta, si se cae deja de contestar y el monitor lo relanza
func Start() {
	go func() {
		if err := serve(); err != nil {
			slog.Error("Healthcheck stopped", "err", err)
		}
	}()
}

func serve() error {
	conn, err := net.ListenPacket(network, fmt.Sprintf(":%d", Port))
	if err != nil {
		return err
	}
	defer conn.Close()

	buf := make([]byte, len(ping))
	for {
		_, addr, err := conn.ReadFrom(buf)
		if err != nil {
			return err
		}
		if _, err := conn.WriteTo([]byte(pong), addr); err != nil {
			slog.Warn("Answering healthcheck", "to", addr, "err", err)
		}
	}
}

// Ping le manda un ping al nodo y espera el pong hasta timeout. Devuelve error si no contesto,
// ej. el contenedor esta caido (ni resuelve el nombre) o el proceso murio
func Ping(host string, timeout time.Duration) error {
	conn, err := net.DialTimeout(network, net.JoinHostPort(host, strconv.Itoa(Port)), timeout)
	if err != nil {
		return err
	}
	defer conn.Close()

	if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
		return err
	}
	if _, err := conn.Write([]byte(ping)); err != nil {
		return err
	}
	buf := make([]byte, len(pong))
	if _, err := conn.Read(buf); err != nil {
		return err
	}
	return nil
}
