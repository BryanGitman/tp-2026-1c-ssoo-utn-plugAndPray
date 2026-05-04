#include <kernel_syscalls.h>

static uint32_t proximo_pid = 1;
pthread_mutex_t mutex_lista = PTHREAD_MUTEX_INITIALIZER;
t_list* io_stdin = NULL; // ← lista global, se inicializa en una función

void inicializar_syscalls() {
    io_stdin = list_create();
}

void crear_proceso(const char* path, uint32_t prioridad, int socket_memory) {
    t_pcb* pcb = malloc(sizeof(t_pcb));
    pcb->id                = proximo_pid++;
    pcb->prioridadOriginal = prioridad;
    pcb->prioridadActual   = prioridad;
    pcb->estadoActual      = ESTADO_NEW;

    notificar_creacion_proceso_a_memory(pcb->id, path, socket_memory);

    push_cola_mutex(cola_new, pcb);
    sem_post(&sem_hayNew);

    log_info(logger, "## %d Se crea el proceso - Estado: NEW", pcb->id);
}

void notificar_creacion_proceso_a_memory(uint32_t pid, const char* path, int socket_memory) {
    t_paquete* p = crear_paquete();
    p->codigo_operacion = OP_ENVIAR_PROCESO_NUEVO;
    agregar_a_paquete(p, &pid, sizeof(uint32_t));
    agregar_a_paquete(p, (void*) path, strlen(path) + 1);
    enviar_paquete(p, socket_memory);
    eliminar_paquete(p);
}

// ← tipos en los parámetros
void finalizar_proceso_syscall(uint32_t pid, int socket_memory) {
    t_paquete* p = crear_paquete();
    p->codigo_operacion = OP_FINALIZAR_PROCESO;
    agregar_a_paquete(p, &pid, sizeof(uint32_t));
    enviar_paquete(p, socket_memory);
    eliminar_paquete(p);

    t_pcb* pcb = buscar_pcb_por_pid(pid);  
    if (pcb) {
        cambiar_estado(pcb, cola_exit);
        free(pcb);
    }
}

t_pcb* buscar_pcb_por_pid(uint32_t pid) {
    t_cola_mutex* colas[] = { cola_new, cola_ready, cola_execute };
    int n_colas = 3;

    for (int c = 0; c < n_colas; c++) {
        t_cola_mutex* cola = colas[c];
        pthread_mutex_lock(&cola->mutex);
        // t_queue internamente es una t_list
        t_list* lista = cola->cola->elements;
        for (int i = 0; i < list_size(lista); i++) {
            t_pcb* pcb = list_get(lista, i);
            if (pcb->id == pid) {
                pthread_mutex_unlock(&cola->mutex);
                return pcb;
            }
        }
        pthread_mutex_unlock(&cola->mutex);
    }

    log_error(logger, "No se encontró PCB con PID %d", pid);
    return NULL;
}

void destruir_mutex(t_mutex* mutex) {
    pthread_mutex_destroy(&mutex->mutex);  // ← destruir
    list_destroy_and_destroy_elements(mutex->procesosBloqueados, free);
    free(mutex);
}

void agregar_mutex_a_lista(t_mutex* mutex) {
    pthread_mutex_lock(&mutex_lista);
    list_add(colaMutex, mutex);
    pthread_mutex_unlock(&mutex_lista);
}

void crear_mutex(char* nombre_mutex) {
    t_mutex* mutex = malloc(sizeof(t_mutex));
    mutex->nombre = strdup(nombre_mutex);   // ← copiar el string
    mutex->valor = 1;
    mutex->procesosBloqueados = list_create();
    pthread_mutex_init(&mutex->mutex, NULL);
    agregar_mutex_a_lista(mutex);
    log_info(logger, "Mutex '%s' creado", nombre_mutex);
}

t_mutex* buscar_mutex_por_id(char* nombre_mutex) {
    pthread_mutex_lock(&mutex_lista);
    t_mutex* encontrado = NULL;
    for (int i = 0; i < list_size(colaMutex); i++) {
        t_mutex* m = list_get(colaMutex, i);
        if (strcmp(m->nombre, nombre_mutex) == 0) {  // ← strcmp en vez de ==
            encontrado = m;
            break;
        }
    }
    pthread_mutex_unlock(&mutex_lista);
    return encontrado;
}

void bloquear_mutex(char* nombre_mutex, uint32_t pid) {
    t_mutex* mutex = buscar_mutex_por_id(nombre_mutex);
    if (!mutex) {
        log_error(logger, "No existe el mutex '%s'", nombre_mutex);
        return;
    }
    pthread_mutex_lock(&mutex->mutex);   // ← fix del segfault
    if (mutex->valor > 0) {
        mutex->valor--;
        log_info(logger, "## (%d) Toma el Mutex '%s'", pid, nombre_mutex);
    } else {
        log_info(logger, "Proceso %d bloqueado esperando mutex '%s'", pid, nombre_mutex);
        list_add(mutex->procesosBloqueados, (void*)(uintptr_t)pid);
        // buscar pcb y moverlo a BLOCK
        t_pcb* pcb = buscar_pcb_por_pid(pid);
        if (pcb) {
            cambiar_estado(pcb, cola_block);
        }
    }
    pthread_mutex_unlock(&mutex->mutex);
}

void desbloquear_mutex(char* nombre_mutex) {
    t_mutex* mutex = buscar_mutex_por_id(nombre_mutex);
    if (!mutex) {
        log_error(logger, "No existe el mutex '%s'", nombre_mutex);
        return;
    }
    pthread_mutex_lock(&mutex->mutex);
    if (list_is_empty(mutex->procesosBloqueados)) {
        mutex->valor++;
        log_info(logger, "Mutex '%s' liberado", nombre_mutex);
    } else {
        uint32_t pid_desbloqueado = (uint32_t)(uintptr_t) list_remove(mutex->procesosBloqueados, 0);
        log_info(logger, "## (%d) Libera el Mutex '%s'", pid_desbloqueado, nombre_mutex);
        t_pcb* pcb = buscar_pcb_por_pid(pid_desbloqueado);
        if (pcb) cambiar_estado(pcb, cola_ready);
    }
    pthread_mutex_unlock(&mutex->mutex);
}

// ← tipos en los parámetros
t_mutex* buscar_mutex_por_id(uint32_t id_mutex) {
    pthread_mutex_lock(&mutex_lista);
    t_mutex* mutex_encontrado = NULL;
    for (int i = 0; i < list_size(colaMutex); i++) {
        t_mutex* mutex = list_get(colaMutex, i);
        if (mutex->id == id_mutex) {
            mutex_encontrado = mutex;
            break;
        }
    }
    pthread_mutex_unlock(&mutex_lista);
    return mutex_encontrado;
}

void manejar_IO_STDOUT(t_list* campos, uint32_t pid) {
    int dir_logica = *(int*) list_get(campos, 2);
    int tamanio    = *(int*) list_get(campos, 3);

    t_io* io = buscar_io_por_tipo(OP_TIPO_STDOUT);
    if (io == NULL) {
        log_error(logger, "No hay IO de tipo STDOUT conectada");
        return; // ← return en vez de break
    }

    t_paquete* paquete_solicitud = crear_paquete();
    paquete_solicitud->codigo_operacion = OP_DATOS_STDOUT;
    agregar_a_paquete(paquete_solicitud, &pid, sizeof(uint32_t));
    agregar_a_paquete(paquete_solicitud, &dir_logica, sizeof(int));
    agregar_a_paquete(paquete_solicitud, &tamanio, sizeof(int));
    enviar_paquete(paquete_solicitud, socket_memory);
    eliminar_paquete(paquete_solicitud);

    int op = recibir_operacion(socket_memory);
    if (op != OP_DATOS_STDOUT) {
        log_error(logger, "Error: operación inesperada del Memory: %d", op);
        return; // ← return en vez de break
    }

    // ← recibir_paquete devuelve t_list*, no t_paquete*
    t_list* campos_respuesta = recibir_paquete(socket_memory);
    int tamanio_respuesta    = *(int*)  list_get(campos_respuesta, 0);
    char* contenido          = (char*)  list_get(campos_respuesta, 1);

    t_paquete* p = crear_paquete();
    p->codigo_operacion = OP_TIPO_STDOUT;
    agregar_a_paquete(p, &pid,      sizeof(uint32_t));
    agregar_a_paquete(p, contenido, tamanio_respuesta);
    enviar_paquete(p, io->socket);
    eliminar_paquete(p);

    list_destroy_and_destroy_elements(campos_respuesta, free);

    cambiar_estado(pid, cola_block);
} // ← llave que faltaba

t_io* buscar_io_por_tipo(int tipo) {
    pthread_mutex_lock(&mutexListaIOs);
    t_io* encontrada = NULL;
    for (int i = 0; i < list_size(listaIOs); i++) {
        t_io* io = list_get(listaIOs, i);
        if (io->tipo == tipo) {
            encontrada = io;
            break;
        }
    }
    pthread_mutex_unlock(&mutexListaIOs);
    return encontrada;
}

void manejar_IO_SLEEP(t_list* campos, uint32_t pid) {
    int tiempo_ms = *(int*) list_get(campos, 2);

    t_io* io = buscar_io_por_tipo(OP_TIPO_SLEEP);
    if (io == NULL) {
        log_error(logger, "No hay IO de tipo SLEEP conectada");
        return; // ← return en vez de break
    }

    t_paquete* p = crear_paquete();
    p->codigo_operacion = OP_TIPO_SLEEP;
    agregar_a_paquete(p, &pid,       sizeof(uint32_t));
    agregar_a_paquete(p, &tiempo_ms, sizeof(int));
    enviar_paquete(p, io->socket);
    eliminar_paquete(p);

    cambiar_estado(pid, cola_block);
}

void manejar_IO_STDIN(t_list* campos, uint32_t pid) {
    int dir_logica = *(int*) list_get(campos, 2);
    int tamanio    = *(int*) list_get(campos, 3);

    t_io* io = buscar_io_por_tipo(OP_TIPO_STDIN);
    if (io == NULL) {
        log_error(logger, "No hay IO de tipo STDIN conectada");
        return;
    }

    // ← tipo correcto t_ioSTDIN*
    t_ioSTDIN* stdin_info = malloc(sizeof(t_ioSTDIN));
    stdin_info->pid               = pid; // ← era io->pid, debería ser pid del proceso
    stdin_info->direccion_logica  = dir_logica;
    stdin_info->tamanio           = tamanio;
    list_add(io_stdin, stdin_info);

    t_paquete* p = crear_paquete();
    p->codigo_operacion = OP_TIPO_STDIN;
    agregar_a_paquete(p, &pid,     sizeof(uint32_t));
    agregar_a_paquete(p, &tamanio, sizeof(int));
    enviar_paquete(p, io->socket);
    eliminar_paquete(p);

    cambiar_estado(pid, cola_block);
}

void manejar_chau_io(int socket) {
    t_list* campos = recibir_paquete(socket);
    int pid        = *(int*) list_get(campos, 0);

    pthread_mutex_lock(&mutexListaIOs);
    t_io* io_actual = NULL;
    for (int i = 0; i < list_size(listaIOs); i++) {
        t_io* io = list_get(listaIOs, i);
        if (io->socket == socket) {
            io_actual = io;
            break; // ← era return, lo que liberaba el mutex nunca
        }
    }
    pthread_mutex_unlock(&mutexListaIOs);

    if (io_actual == NULL) {
        log_error(logger, "No se encontró IO con socket %d", socket);
        list_destroy_and_destroy_elements(campos, free);
        return;
    }

    if (io_actual->tipo == OP_TIPO_STDIN) {
        char* bytes = (char*) list_get(campos, 1);
        t_ioSTDIN* stdin_info = buscar_stdin_info_por_pid(pid);
        if (stdin_info == NULL) {
            log_error(logger, "No se encontró info de STDIN para PID %d", pid);
            list_destroy_and_destroy_elements(campos, free);
            return;
        }
        t_paquete* p = crear_paquete();
        p->codigo_operacion = OP_SOLICITAR_ESCRITURA_STDIN;
        agregar_a_paquete(p, &pid, sizeof(uint32_t));
        agregar_a_paquete(p, bytes,                        stdin_info->tamanio);
        agregar_a_paquete(p, &stdin_info->tamanio,         sizeof(int));
        agregar_a_paquete(p, &stdin_info->direccion_logica, sizeof(int));
        enviar_paquete(p, socket_memory); // ← era io->socket que no existe en este scope
        eliminar_paquete(p);
    }

    log_info(logger, "## (%d) finalizó IO y pasa a READY / SUSP. READY", pid);
    cambiar_estado(pid, cola_ready); // ← faltaba mover el proceso a ready
    list_destroy_and_destroy_elements(campos, free);
}

t_ioSTDIN* buscar_stdin_info_por_pid(int pid) {
    for (int i = 0; i < list_size(io_stdin); i++) {
        t_ioSTDIN* info = list_get(io_stdin, i);
        if (info->pid == pid) {
            return info;
        }
    }
    return NULL;
}