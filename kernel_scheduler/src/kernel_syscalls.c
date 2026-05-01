#include <kernel_syscalls.h>

static uint32_t proximo_pid = 1; // el 0 ya fue creado en inicializar_planificacion
pthread_mutex_t mutex_lista = PTHREAD_MUTEX_INITIALIZER;
ioSTDIN* io_stdin = list_create();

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
    agregar_a_paquete(p, (void*) path, strlen(path) + 1);
    enviar_paquete(p, socket_memory); // el fd global de conexión al Memory
    eliminar_paquete(p);
    // opcionalmente esperar ACK del Memory antes de encolar
}

void finalizar_proceso(pid, socket_memory) {
        // Avisarle al Kernel Memory que el proceso finalizó para que libere su contexto
        t_paquete* p = crear_paquete();
        p->codigo_operacion = OP_FINALIZAR_PROCESO;
        agregar_a_paquete(p, &pid, sizeof(uint32_t));
        enviar_paquete(p, socket_memory);
        eliminar_paquete(p);
    
        cambiar_estado(pid, cola_exit); // el pcb ya viene sacado de su cola origen
}

void crear_mutex(id_mutex) {
    t_mutex* mutex = malloc(sizeof(t_mutex));
    mutex->id = id_mutex;
    mutex->valor = 1; // mutex inicialmente disponible
    mutex->procesosBloqueados = list_create();
    agregar_mutex_a_lista(mutex); 
}

void agregar_mutex_a_lista(t_mutex* mutex) {
    pthread_mutex_lock(&mutex_lista); // proteger acceso a la lista de mutex
    list_add(colaMutex, mutex);
    pthread_mutex_unlock(&mutex_lista);
}

void bloquear_mutex(id_mutex, pid) {

    // Buscar el mutex por id
    t_mutex* mutex = buscar_mutex_por_id(id_mutex);
    if (!mutex) {
        log_error(logger, "No existe el mutex con ID %d", id_mutex);
        return;
    }

    pthread_mutex_lock(&mutex->mutex); // proteger acceso al mutex

    if (mutex->valor > 0) {
        // El mutex está disponible, se bloquea y se asigna al proceso
        mutex->valor--;
        log_info(logger, "## (%d) Toma el Mutex %d", pid, id_mutex);
    } else {
        // El mutex no está disponible, se bloquea el proceso
        log_info(logger, "Proceso %d bloqueado esperando el mutex %d", pid, id_mutex);
        list_add(mutex->procesosBloqueados, (void*)(uintptr_t)pid); // almacenar el PID del proceso bloqueado
        cambiar_estado(pid, cola_block); // mover proceso a estado BLOCK
    }

    pthread_mutex_unlock(&mutex->mutex);
}

void desbloquear_mutex(id_mutex) {
    // Buscar el mutex por id
    t_mutex* mutex = buscar_mutex_por_id(id_mutex);
    if (!mutex) {
        log_error(logger, "No existe el mutex con ID %d", id_mutex);
        return;
    }

    pthread_mutex_lock(&mutex->mutex); // proteger acceso al mutex

    if (list_is_empty(mutex->procesosBloqueados)) {
        // No hay procesos bloqueados, simplemente liberar el mutex
        mutex->valor++;
        log_info(logger, "Mutex %d liberado", id_mutex);
    } else {
        // Hay procesos bloqueados, desbloquear el primero en la lista
        uint32_t pid_desbloqueado = (uint32_t)(uintptr_t) list_remove(mutex->procesosBloqueados, 0); // obtener PID del proceso a desbloquear
        log_info(logger, "## (%d) Libera el Mutex %d”", pid_desbloqueado, id_mutex);
        cambiar_estado(pid_desbloqueado, cola_ready); // mover proceso desbloqueado a estado READY
    }

    pthread_mutex_unlock(&mutex->mutex);
}

t_mutex* buscar_mutex_por_id(id_mutex) {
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

void destruir_mutex(t_mutex* mutex) {
    list_destroy_and_destroy_elements(mutex->procesosBloqueados, free);
    free(mutex);
}

void manejar_IO_STDOUT (t_list* campos, uint32_t pid) {
    //recibimos parametros y pid de cpu, falta el contexto tmb
    int dir_logica   = *(int*) list_get(campos, 2);
    int tamanio      = *(int*) list_get(campos, 3);

    //aca hay que pedirle los bytes al kernel memory de la direccion logica y el tamaño
    //que nos paso cpu

    char* contenido = NULL; //esto despues va a ser lo que nos devuelva KM

    t_io* io = buscar_io_por_tipo(OP_TIPO_STDOUT); 
    if (io == NULL) {
        log_error(logger, "No hay IO de tipo STDOUT conectada");
        return;
    }

    // solicitamos datos de kernel memory
    t_paquete* paquete_solicitud = crear_paquete();
    paquete_solicitud->codigo_operacion = OP_SOLICITAR_DATOS_STDOUT;
    agregar_a_paquete(paquete_solicitud, &dir_logica, sizeof(int));
    agregar_a_paquete(paquete_solicitud, &tamanio, sizeof(int));
    enviar_paquete(paquete_solicitud, socket_memory);
    eliminar_paquete(paquete_solicitud);

    // recibimos datos de kernel memory

    t_paquete* respuesta = recibir_paquete(socket_memory);
    if (respuesta->codigo_operacion != OP_SOLICITAR_DATOS_STDOUT) {
        log_error(logger, "Error: se esperaba OP_SOLICITAR_DATOS_STDOUT como respuesta, pero se recibió %d", respuesta->codigo_operacion);
        eliminar_paquete(respuesta);
        break;
    } else {
        // deserializamos la respuesta
        char* contenido = NULL;
        int tamanio = 0;

        int offset = 0;
        memcpy(&tamanio, respuesta->buffer->stream + offset, sizeof(int));
        offset += sizeof(int);

        contenido = malloc(tamanio);
        memcpy(contenido, respuesta->buffer->stream + offset, tamanio);
        offset += tamanio;

        eliminar_paquete(respuesta);

    //enviamos el paquete
        t_paquete* p = crear_paquete();
        p->codigo_operacion = OP_TIPO_STDOUT;
        agregar_a_paquete(p, &pid,      sizeof(int));
        agregar_a_paquete(p, contenido, tamanio);
        enviar_paquete(p, io->socket);
        eliminar_paquete(p);
        //vamos a tener que hacer un list destroy para el paquete q recibimos de KM
        //list_destroy_and_destroy_elements(campos_contexto, free);

        //mover proceso a block
        cambiar_estado(pid, cola_block);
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
    //recibimos parametros y pid de cpu, falta el contexto tmb
    int tiempo_ms  = *(int*) list_get(campos, 2);

    t_io* io = buscar_io_por_tipo(OP_TIPO_SLEEP); 
    if (io == NULL) {
        log_error(logger, "No hay IO de tipo SLEEP conectada");
        break;
    }

    t_paquete* p = crear_paquete();
    p->codigo_operacion = OP_TIPO_SLEEP;
    agregar_a_paquete(p, &pid,       sizeof(int));
    agregar_a_paquete(p, &tiempo_ms, sizeof(int));
    enviar_paquete(p, io->socket);
    eliminar_paquete(p);

    //aca viene lo de mover el proceso al estado block
    cambiar_estado(pid, cola_block);
}

void manejar_IO_STDIN(t_list* campos, uint32_t pid) {
    //recibimos parametros, falta el contexto tmb
    int dir_logica = *(int*) list_get(campos, 2);
    int tamanio    = *(int*) list_get(campos, 3);

    t_io* io = buscar_io_por_tipo(OP_TIPO_STDIN); 
    if (io == NULL) {
        log_error(logger, "No hay IO de tipo STDIN conectada");
        break;
    }

    struct ioSTDIN* stdin_info = malloc(sizeof(struct ioSTDIN));
    stdin_info->pid = io->pid;
    stdin_info->direccion_logica = dir_logica;
    stdin_info->tamanio = tamanio;
    list_add(io_stdin, stdin_info); // guardamos la info de la IO de tipo stdin para cuando nos devuelva el resultado

    //enviamos el paquete
    t_paquete* p = crear_paquete();
    p->codigo_operacion = OP_TIPO_STDIN;
    agregar_a_paquete(p, &pid,     sizeof(int));
    agregar_a_paquete(p, &tamanio, sizeof(int));
    enviar_paquete(p, io->socket);
    eliminar_paquete(p);

    //hay que ver la forma de como guardamos la direccion logica para el retorno de la io
    //porque le tenemos que dar esa direccion y tamaño al kernel memory

    cambiar_estado(pid, cola_block);
}

void manejar_chau_io(int socket) {
    t_list* campos = recibir_paquete(sock);
    int pid        = *(int*) list_get(campos, 0);

    //buscamos el tipo de io que nos esta devolviendo a traves del socket de la conexion 
    pthread_mutex_lock(&mutexListaIOs); 
    t_io* io_actual = NULL;
    for (int i = 0; i < list_size(listaIOs); i++) {
        t_io* io = list_get(listaIOs, i);
        if (io->socket == sock) {
            io_actual = io;
            break;
        }
    }
    pthread_mutex_unlock(&mutexListaIOs); 

    if(io_actual->tipo == OP_TIPO_STDIN){
        //solo la io de tipo stdin nos va a devolver algo mas que el pid
        //por lo cual debemos deserializar el campo 1 si es de este tipo de io
        char* bytes = (char*) list_get(campos, 1); 
        struct ioSTDIN* stdin_info = buscar_stdin_info_por_pid(pid); // con el pid buscamos la info de direccion logica y tamaño para enviarselo a kernel memory y que lo guarde para cuando el proceso haga el syscall de stdin
        t_paquete* p = crear_paquete();
        p->codigo_operacion = OP_TIPO_STDIN;
        agregar_a_paquete(p, &bytes, stdin_info->tamanio);
        agregar_a_paquete(p, &stdin_info->tamanio, sizeof(int)); // no tamos seguras de si tenemos q enviar this or not
        agregar_a_paquete(p, &stdin_info->direccion_logica, sizeof(int));
        enviar_paquete(p, io->socket);
        eliminar_paquete(p);
    }

    log_info(logger, "## (%d) finalizó IO y pasa a READY / SUSP. READY", pid);
    list_destroy_and_destroy_elements(campos, free);
}

struct ioSTDIN* buscar_stdin_info_por_pid(int pid) {
    for (int i = 0; i < list_size(io_stdin); i++) {
        struct ioSTDIN* info = list_get(io_stdin, i);
        if (info->pid == pid) {
            return info;
        }
    }
    return NULL;
}