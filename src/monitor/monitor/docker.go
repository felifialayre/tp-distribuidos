package monitor

import (
	"fmt"
	"os/exec"
)

// dockerStart es lo mismo que correr docker start <container> en la terminal. Usa el cli de docker
// contra el socket montado en el contenedor.
// Si el contenedor ya estaba corriendo no falla, no hace nada
func dockerStart(container string) error {
	out, err := exec.Command("docker", "start", container).CombinedOutput()
	if err != nil {
		return fmt.Errorf("docker start %s: %w: %s", container, err, out)
	}
	return nil
}
