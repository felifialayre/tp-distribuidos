package monitor

import (
	"fmt"
	"os/exec"
	"strconv"
)

// stopTimeout es cuanto espera compose a que el contenedor viejo cierre solo antes de matarlo. Casi
// siempre ya esta muerto, pero si quedo colgado (vivo pero sin contestar el ping) no se espera mucho
const stopTimeout = 2

// dockerRecreate relanza un nodo creando un contenedor nuevo, no reusa el viejo (puede haber quedado
// en cualquier estado). Lo que tiene que sobrevivir esta en su volumen, y compose se lo monta al nuevo.
func dockerRecreate(container, projectDir string) error {
	out, err := exec.Command("docker", "compose", "--project-directory", projectDir,
		"up", "--detach", "--no-deps", "--no-build", "--force-recreate",
		"--timeout", strconv.Itoa(stopTimeout), container).CombinedOutput()
	if err != nil {
		return fmt.Errorf("docker compose up %s: %w: %s", container, err, out)
	}
	return nil
}
