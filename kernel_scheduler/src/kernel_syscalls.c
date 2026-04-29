#include <kernel_syscalls.h>

static uint32_t proximo_pid = 1; // el 0 ya fue creado en inicializar_planificacion

void crear_proceso(const char* path, uint32_t prioridad, int socket_memory) {
    t_pcb* pcb = malloc(sizeof(t_pcb));
    pcb->id               = proximo_pid++;
    pcb->prioridadOriginal = prioridad;
    pcb->prioridadActual   = prioridad;
    pcb->estadoActual      = ESTADO_NEW;

    // Avisarle al Kernel Memory que existe este proceso nuevo
    // para que cree su contexto de ejecución y cargue el archivo
    notificar_creacion_proceso_a_memory(pcb->id, path, socket_memory);

    push_cola_mutex(cola_new, pcb);
    sem_post(&sem_hayNew);

    log_info(logger, "## %d Se crea el proceso - Estado: NEW", pcb->id);
}

void notificar_creacion_proceso_a_memory(uint32_t pid, const char* path, int socket_memory) {
    t_paquete* p = crear_paquete();
    p->codigo_operacion = OP_ENVIAR_PROCESO_NUEVO;
    agregar_a_paquete(p, &pid, sizeof(uint32_t));
    agregar_a_paquete(p, &path, strlen(path) + 1);
    enviar_paquete(p, socket_memory); // el fd global de conexión al Memory
    eliminar_paquete(p);
    // opcionalmente esperar ACK del Memory antes de encolar
}