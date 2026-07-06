#include <string.h>
#include <kernel_planificacion.h> 
#include <kernel_syscalls.h>


static uint32_t proximo_pid = 1;
pthread_mutex_t mutex_lista = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t mutex_socket_memory = PTHREAD_MUTEX_INITIALIZER;
t_list* io_stdin = NULL; 
t_list*         procesos_pendientes_memory;
pthread_mutex_t mutex_pendientes_memory = PTHREAD_MUTEX_INITIALIZER;
uint32_t pid_stdout_pendiente = 0;
pthread_mutex_t mutex_stdout_pendiente = PTHREAD_MUTEX_INITIALIZER;
uint32_t pid_mem_alloc_pendiente = 0;
pthread_mutex_t mutex_mem_alloc_pendiente = PTHREAD_MUTEX_INITIALIZER;
uint32_t pid_mem_free_pendiente = 0;
pthread_mutex_t mutex_mem_free_pendiente = PTHREAD_MUTEX_INITIALIZER;

void inicializar_syscalls() {
    io_stdin = list_create();
    colaMutex = list_create();
    procesos_pendientes_memory = list_create(); //lista de procesos q necesitan confirmacion de memory  
}

void crear_proceso(const char* path, uint32_t prioridad, int socket_memory) {
    t_pcb* pcb = malloc(sizeof(t_pcb));
    pcb->id                = proximo_pid++;
    pcb->prioridadOriginal = prioridad;
    pcb->prioridadActual   = prioridad;
    pcb->estadoActual      = ESTADO_NEW;
    sem_init(&pcb->sem_cancelado, 0, 0); // siempre inicializado

    pthread_mutex_lock(&mutex_pendientes_memory);
    list_add(procesos_pendientes_memory, pcb);
    pthread_mutex_unlock(&mutex_pendientes_memory);

    pthread_mutex_lock(&mutex_socket_memory);
    enviar_path_proceso_a_memoria(path, pcb->id, socket_memory);
    pthread_mutex_unlock(&mutex_socket_memory);

    loggear_info(logger, &mutex_logger, "## %d Se crea el proceso - Estado: NEW", pcb->id);
}

void finalizar_proceso_syscall(uint32_t pid, int socket_memory) {
    loggear_info(logger, &mutex_logger, "DEBUG: mandando OP_FINALIZAR_PROCESO para PID=%u", pid);
    t_paquete* p = crear_paquete();
    p->codigo_operacion = OP_FINALIZAR_PROCESO;
    agregar_a_paquete(p, &pid, sizeof(uint32_t));
    pthread_mutex_lock(&mutex_socket_memory);
    enviar_paquete(p, socket_memory);
    pthread_mutex_unlock(&mutex_socket_memory);
    eliminar_paquete(p);

    t_pcb* pcb = buscar_pcb_por_pid(pid);  
    if (pcb) {
        sem_post(&pcb->sem_cancelado); 
        cambiar_estado(pcb, cola_exit);
    }
}

//PREGUNTAR A DAMIAN, NO VAYA A SER QUE HICE CAGADA (SOY AYE)
void confirmar_proceso_creado(uint32_t pid) {
    pthread_mutex_lock(&mutex_pendientes_memory);
    t_pcb* pcb = NULL;
    for (int i = 0; i < list_size(procesos_pendientes_memory); i++) {
        t_pcb* p = list_get(procesos_pendientes_memory, i);
        if (p->id == pid) {
            pcb = list_remove(procesos_pendientes_memory, i);
            break;
        }
    }
    pthread_mutex_unlock(&mutex_pendientes_memory);

    if (pcb) {
        push_cola_mutex(cola_new, pcb);
        sem_post(&sem_hayNew);
        loggear_info(logger, &mutex_logger, "## %d confirmado por Memory - ingresa a cola NEW", pcb->id);
    } else {
        loggear_error(logger, &mutex_logger, "confirmar_proceso_creado: no se encontró PID %u en pendientes", pid);
    }
}

void enviar_contexto_a_memory(t_list* campos_contexto, int socket_memory) {
    if (!campos_contexto) return;

    int total = list_size(campos_contexto);
    if (total < 3) {
        loggear_error(logger, &mutex_logger, "campos_contexto incompleto: %d elementos", total);
        list_destroy_and_destroy_elements(campos_contexto, free);
        return;
    }

    int cant_segmentos = *(int*) list_get(campos_contexto, 2);
    if (cant_segmentos < 0 || (3 + cant_segmentos) > total) {
        loggear_error(logger, &mutex_logger, "cant_segmentos inválido: %d (total campos: %d)", cant_segmentos, total);
        list_destroy_and_destroy_elements(campos_contexto, free);
        return;
    }

    t_paquete* paquete_contexto = crear_paquete();
    paquete_contexto->codigo_operacion = OP_DEVOLVER_CONTEXTO;
    agregar_a_paquete(paquete_contexto, list_get(campos_contexto, 0), sizeof(uint32_t));
    agregar_a_paquete(paquete_contexto, list_get(campos_contexto, 1), sizeof(t_registros));
    agregar_a_paquete(paquete_contexto, &cant_segmentos, sizeof(int));
    for (int i = 0; i < cant_segmentos; i++) {
        agregar_a_paquete(paquete_contexto, list_get(campos_contexto, 3 + i), sizeof(t_segmento));
    }

    pthread_mutex_lock(&mutex_socket_memory);
    enviar_paquete(paquete_contexto, socket_memory);
    pthread_mutex_unlock(&mutex_socket_memory);

    eliminar_paquete(paquete_contexto);
    list_destroy_and_destroy_elements(campos_contexto, free);
}


t_pcb* buscar_pcb_por_pid(uint32_t pid) {
    t_cola_mutex* colas[] = { cola_new, cola_ready, cola_execute, cola_block, cola_exit, cola_susp_block, cola_susp_ready };
    int n_colas = sizeof(colas) / sizeof(colas[0]);

    for (int c = 0; c < n_colas; c++) {
        t_cola_mutex* cola = colas[c];
        if (!cola || !cola->cola) continue;

        pthread_mutex_lock(&cola->mutex);
        t_list* lista = cola->cola->elements;
        if (lista) {
            for (int i = 0; i < list_size(lista); i++) {
                t_pcb* pcb = list_get(lista, i);
                if (pcb && pcb->id == pid) {
                    pthread_mutex_unlock(&cola->mutex);
                    return pcb;
                }
            }
        }
        pthread_mutex_unlock(&cola->mutex);
    }

    loggear_error(logger, &mutex_logger, "No se encontró PCB con PID %d", pid);
    return NULL;
}

void destruir_mutex(t_mutex* mutex) {
    pthread_mutex_destroy(&mutex->mutex);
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
    mutex->nombre = strdup(nombre_mutex);
    mutex->valor = 1;
    mutex->pid_duenio = 0;
    mutex->procesosBloqueados = list_create();
    pthread_mutex_init(&mutex->mutex, NULL);
    agregar_mutex_a_lista(mutex);
    loggear_info(logger, &mutex_logger, "Mutex '%s' creado", nombre_mutex);
}

bool bloquear_mutex(char* nombre_mutex, uint32_t pid) {
    t_mutex* mutex = buscar_mutex_por_id(nombre_mutex);
    if (!mutex) {
        loggear_error(logger, &mutex_logger, "No existe el mutex '%s'", nombre_mutex);
        return false;
    }

    pthread_mutex_lock(&mutex->mutex);

    if (mutex->valor > 0) {
        // mutex libre: el proceso lo toma y sigue ejecutando
        mutex->valor--;
        mutex->pid_duenio = pid;
        loggear_info(logger, &mutex_logger, "## (%d) Toma el Mutex '%s'", pid, nombre_mutex);
        pthread_mutex_unlock(&mutex->mutex);
        return false; // NO fue bloqueado
    } else {
        // mutex tomado: el proceso queda bloqueado
        loggear_info(logger, &mutex_logger, "## (%d) Bloqueado esperando Mutex '%s'", pid, nombre_mutex);
        list_add(mutex->procesosBloqueados, (void*)(uintptr_t)pid);

        // Herencia de prioridades: el dueño hereda la prioridad más alta
        // de todos los procesos que están esperando este mutex.
        // Prioridad 0 = mayor prioridad, por eso buscamos el valor MÍNIMO.
        t_pcb* pcb_duenio = buscar_pcb_por_pid(mutex->pid_duenio);
        t_pcb* pcb_nuevo  = buscar_pcb_por_pid(pid);

        if (pcb_duenio && pcb_nuevo &&
            pcb_nuevo->prioridadActual < pcb_duenio->prioridadActual) {

            uint32_t prio_anterior = pcb_duenio->prioridadActual;
            pcb_duenio->prioridadActual = pcb_nuevo->prioridadActual;

            loggear_info(logger, &mutex_logger,
                "## %d Cambio de prioridad: %d - %d",
                pcb_duenio->id, prio_anterior, pcb_duenio->prioridadActual);

            // Si el dueño está en READY en CMN, reubicarlo en la cola correcta
            if (pcb_duenio->estadoActual == ESTADO_READY && algoritmo_es_cmn) {
                sacar_pcb_de_ready_cmn(pcb_duenio);
                push_ready_cmn(pcb_duenio);
            }
        }

        t_pcb* pcb = buscar_pcb_por_pid(pid);
        if (pcb) {
            cambiar_estado(pcb, cola_block);
        }
        pthread_mutex_unlock(&mutex->mutex);
        return true; // fue bloqueado
    }
}

void desbloquear_mutex(char* nombre_mutex) {
    t_mutex* mutex = buscar_mutex_por_id(nombre_mutex);
    if (!mutex) {
        loggear_error(logger, &mutex_logger, "No existe el mutex '%s'", nombre_mutex);
        return;
    }

    pthread_mutex_lock(&mutex->mutex);

    // Restaurar prioridad original del proceso que libera el mutex
    t_pcb* pcb_liberador = buscar_pcb_por_pid(mutex->pid_duenio);
    if (pcb_liberador &&
        pcb_liberador->prioridadActual != pcb_liberador->prioridadOriginal) {
        uint32_t prio_anterior = pcb_liberador->prioridadActual;
        pcb_liberador->prioridadActual = pcb_liberador->prioridadOriginal;
        loggear_info(logger, &mutex_logger,
            "## %d Cambio de prioridad: %d - %d",
            pcb_liberador->id, prio_anterior, pcb_liberador->prioridadActual);
    }

    loggear_info(logger, &mutex_logger, "## (%d) Libera el Mutex '%s'", mutex->pid_duenio, nombre_mutex);

    if (list_is_empty(mutex->procesosBloqueados)) {
        // nadie esperaba, se libera el mutex
        mutex->valor++;
        mutex->pid_duenio = 0;
    } else {
        // hay un proceso esperando: lo despertamos y pasa a ser el nuevo dueño
        uint32_t pid_siguiente = (uint32_t)(uintptr_t) list_remove(mutex->procesosBloqueados, 0);
        mutex->pid_duenio = pid_siguiente;
        loggear_info(logger, &mutex_logger, "## (%d) Toma el Mutex '%s'", pid_siguiente, nombre_mutex);
        t_pcb* pcb = buscar_pcb_por_pid(pid_siguiente);
        if (pcb) {
            cambiar_estado(pcb, cola_ready);
            if (algoritmo_es_cmn)
                sem_post(&sem_hayReady_cmn);
            else
                sem_post(&sem_hayReady);
        }
        // el mutex queda tomado por el proceso que acabamos de despertar (valor sigue en 0)
    }

    pthread_mutex_unlock(&mutex->mutex);
}

t_mutex* buscar_mutex_por_id(char* nombre_mutex) {
    pthread_mutex_lock(&mutex_lista);
    t_mutex* mutex_encontrado = NULL;
    for (int i = 0; i < list_size(colaMutex); i++) {
        t_mutex* mutex = list_get(colaMutex, i);
        if (strcmp(mutex->nombre, nombre_mutex) == 0) {
            mutex_encontrado = mutex;
            break;
        }
    }
    pthread_mutex_unlock(&mutex_lista);
    return mutex_encontrado;
}

void manejar_IO_STDOUT(t_list* campos, uint32_t pid, int socket_memory) {
    uint32_t dir_logica = *(uint32_t*) list_get(campos, 2);
    uint32_t tamanio    = *(uint32_t*) list_get(campos, 3);

    t_io* io = buscar_io_por_tipo(OP_TIPO_STDOUT);
    if (io == NULL) {
        loggear_error(logger, &mutex_logger, "No hay IO de tipo STDOUT conectada");
        return;
    }

    //atender_servidor va a recibir
    // la respuesta OP_DATOS_STDOUT y ahí reenvía a la IO y desbloquea

    // ahora el paquete que recibimos de memory lo manejamos en atender_servidor
    t_paquete* paquete_solicitud = crear_paquete();
    paquete_solicitud->codigo_operacion = OP_SOLICITAR_DATOS_STDOUT;
    agregar_a_paquete(paquete_solicitud, &pid, sizeof(uint32_t));
    agregar_a_paquete(paquete_solicitud, &dir_logica, sizeof(int));
    agregar_a_paquete(paquete_solicitud, &tamanio, sizeof(int));

    pthread_mutex_lock(&mutex_stdout_pendiente);
    pid_stdout_pendiente = pid;
    pthread_mutex_unlock(&mutex_stdout_pendiente);

    pthread_mutex_lock(&mutex_socket_memory);
    enviar_paquete(paquete_solicitud, socket_memory);
    pthread_mutex_unlock(&mutex_socket_memory);

    eliminar_paquete(paquete_solicitud);
}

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
    int tiempo_ms = atoi((char*) list_get(campos, 2));

    t_io* io = buscar_io_por_tipo(OP_TIPO_SLEEP);
    if (io == NULL) {
        loggear_error(logger, &mutex_logger, "No hay IO de tipo SLEEP conectada");
        return;
    }


    t_paquete* p = crear_paquete();
    p->codigo_operacion = OP_TIPO_SLEEP;
    agregar_a_paquete(p, &pid,       sizeof(uint32_t));
    agregar_a_paquete(p, &tiempo_ms, sizeof(int));
    enviar_paquete(p, io->socket);
    eliminar_paquete(p);
}

void manejar_IO_STDIN(t_list* campos, uint32_t pid, int socket_memory) {
    uint32_t dir_logica = *(uint32_t*) list_get(campos, 2);
    uint32_t tamanio    = *(uint32_t*) list_get(campos, 3);

    t_io* io = buscar_io_por_tipo(OP_TIPO_STDIN);
    if (io == NULL) {
        loggear_error(logger, &mutex_logger, "No hay IO de tipo STDIN conectada");
        return;
    }

    t_ioSTDIN* stdin_info = malloc(sizeof(t_ioSTDIN));
    stdin_info->pid               = pid;
    stdin_info->direccion_logica  = dir_logica;
    stdin_info->tamanio           = tamanio;
    list_add(io_stdin, stdin_info);

    t_paquete* p = crear_paquete();
    p->codigo_operacion = OP_TIPO_STDIN;
    agregar_a_paquete(p, &pid,     sizeof(uint32_t));
    agregar_a_paquete(p, &tamanio, sizeof(int));
    enviar_paquete(p, io->socket);
    eliminar_paquete(p);
}

void manejar_chau_io(int socket_io, int socket_memory_peticiones) {
    t_list* campos = recibir_paquete(socket_io);
    uint32_t pid = *(uint32_t*) list_get(campos, 0);

    pthread_mutex_lock(&mutexListaIOs);
    t_io* io_actual = NULL;
    for (int i = 0; i < list_size(listaIOs); i++) {
        t_io* io = list_get(listaIOs, i);
        if (io->socket == socket_io) {
            io_actual = io;
            break;
        }
    }
    pthread_mutex_unlock(&mutexListaIOs);

    if (io_actual == NULL) {
        loggear_error(logger, &mutex_logger, "No se encontró IO con socket %d", socket_io);
        list_destroy_and_destroy_elements(campos, free);
        return;
    }

    if (io_actual->tipo == OP_TIPO_STDIN) {
        char* bytes = (char*) list_get(campos, 1);
        t_ioSTDIN* stdin_info = buscar_stdin_info_por_pid(pid);
        if (stdin_info == NULL) {
            loggear_error(logger, &mutex_logger, "No se encontró info de STDIN para PID %d", pid);
            list_destroy_and_destroy_elements(campos, free);
            return;
        }

        pthread_mutex_lock(&mutex_stdin_pendiente);
        pid_stdin_pendiente = pid;
        pthread_mutex_unlock(&mutex_stdin_pendiente);

        t_paquete* p = crear_paquete();
        p->codigo_operacion = OP_SOLICITAR_ESCRITURA_STDIN;
        agregar_a_paquete(p, &pid, sizeof(uint32_t));
        agregar_a_paquete(p, bytes,                        stdin_info->tamanio);
        agregar_a_paquete(p, &stdin_info->tamanio,         sizeof(int));
        agregar_a_paquete(p, &stdin_info->direccion_logica, sizeof(int));
        enviar_paquete(p, socket_memory_peticiones);
        eliminar_paquete(p);

        list_destroy_and_destroy_elements(campos, free);
        //aca retorna para que memory despues confirme que esta todo ok y ahi es cuando se 
        //desbloquea y replanifica el proceso
        return; 
    }

    loggear_info(logger, &mutex_logger, "## (%d) finalizó IO y pasa a READY / SUSP. READY", pid);
    replanificar(pid);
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

void manejar_mem_alloc(uint32_t pid, uint32_t id_segmento, uint32_t tamanio, int socket_memory) {
    pthread_mutex_lock(&mutex_mem_alloc_pendiente);
    pid_mem_alloc_pendiente = pid;
    pthread_mutex_unlock(&mutex_mem_alloc_pendiente);

    t_paquete* p = crear_paquete();
    p->codigo_operacion = OP_MEM_ALLOC;
    agregar_a_paquete(p, &pid, sizeof(uint32_t));
    agregar_a_paquete(p, &id_segmento, sizeof(uint32_t));
    agregar_a_paquete(p, &tamanio, sizeof(uint32_t));

    pthread_mutex_lock(&mutex_socket_memory);
    enviar_paquete(p, socket_memory);
    pthread_mutex_unlock(&mutex_socket_memory);

    eliminar_paquete(p);
}

void manejar_mem_free(uint32_t pid, uint32_t dir_logica, int socket_memory) {
    pthread_mutex_lock(&mutex_mem_free_pendiente);
    pid_mem_free_pendiente = pid;
    pthread_mutex_unlock(&mutex_mem_free_pendiente);

    t_paquete* p = crear_paquete();
    p->codigo_operacion = OP_MEM_FREE;
    agregar_a_paquete(p, &pid, sizeof(uint32_t));
    agregar_a_paquete(p, &dir_logica, sizeof(uint32_t));

    pthread_mutex_lock(&mutex_socket_memory);
    enviar_paquete(p, socket_memory);
    pthread_mutex_unlock(&mutex_socket_memory);

    eliminar_paquete(p);
}

t_cpu_scheduler* buscar_cpu_por_id(uint32_t id_cpu) {
    pthread_mutex_lock(&mutexCPUsConectados);
    t_cpu_scheduler* cpu_encontrada = NULL;
    for (int i = 0; i < list_size(listaCPUsConectados); i++) {
        t_cpu_scheduler* cpu = list_get(listaCPUsConectados, i);
        if (cpu->id == id_cpu) {
            cpu_encontrada = cpu;
            break;
        }
    }
    pthread_mutex_unlock(&mutexCPUsConectados);
    return cpu_encontrada;
}