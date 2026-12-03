package logmsg

const (
	SigtermReceived       = "SIGTERM received, shutting down"
	LoadingConfig         = "While loading config"
	HandlingMessage       = "Handling message"
	DiscardedClientClosed = "Discarded, client already closed"
	ClientDisconnected    = "Client disconnected, deleting its state"
)
