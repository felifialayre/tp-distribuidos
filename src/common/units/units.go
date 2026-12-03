package units

// Son constantes sin tipo a proposito: los topes se comparan con int, uint32 e int64 segun el caso
// No son KB o MB porque son potencias de 2 (desplazar un bit a la izq)
const (
	KiB = 1 << 10
	MiB = 1 << 20
)
