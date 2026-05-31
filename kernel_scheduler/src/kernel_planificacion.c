#include <kernel_planificacion.h>
#include <kernel_syscalls.h>
#include "utils/estructuras.h"

// globales
t_cola_mutex* cola_new;
t_cola_mutex* cola_ready;
t_cola_mutex* cola_execute;
t_cola_mutex* cola_exit;
t_cola_mutex* cola_block;
sem_t sem_hayReady;
sem_t sem_cpusDisponibles;
sem_t sem_hayNew;
sem_t sem_hayExit;
sem_t sem_timer;
t_cola_mutex* cola_cpus_libres;
t_list* colaMutex;

volatile int bsod_activo = 0;
pthread_mutex_t mutex_bsod = PTHREAD_MUTEX_INITIALIZER;
sem_t sem_cpus_terminadas;

static pthread_t hilo_plp;
static pthread_t hilo_pcp;

sem_t sem_hayReady_cmn;
t_cola_cmn** colas_cmn = NULL;
int cantidad_colas_cmn = 0;

void mover_a_ready(t_pcb* pcb) {
    char* algoritmo = config_get_string_value(cfg, "PLANIFICATION_ALGORITHM");

    if (strcmp(algoritmo, "CMN") == 0) {
        t_cola_mutex* cola_origen = obtener_cola_por_estado(pcb->estadoActual);
        if (cola_origen) sacar_pcb_de_cola(cola_origen, pcb);

        estado estado_anterior = pcb->estadoActual; // <-- guardar antes
        pcb->estadoActual = ESTADO_READY;

        loggear_info(logger, &mutex_logger,
            "## (%d) Pasa del estado %s al estado READY (cola %d)",
            pcb->id, estado_a_string(estado_anterior), pcb->prioridadActual);

        push_ready_cmn(pcb);
        intentar_desalojo_cmn(pcb);
    } else {
        cambiar_estado(pcb, cola_ready);
        sem_post(&sem_hayReady);
    }
}

void inicializar_planificacion(const char* path_proceso0, int socket_memory) {

    inicializar_colas();
    iniciarSemaforos();
    t_pcb* pcb0 = malloc(sizeof(t_pcb));
    pcb0->id                = 0;
    pcb0->prioridadOriginal = 0;
    pcb0->prioridadActual   = pcb0->prioridadOriginal;
    pcb0->estadoActual = ESTADO_NEW;
    sem_init(&pcb0->sem_cancelado, 0, 0);

    pthread_mutex_lock(&mutex_socket_memory);
    enviar_path_proceso_a_memoria(path_proceso0, pcb0->id, socket_memory);
    pthread_mutex_unlock(&mutex_socket_memory);

    pthread_mutex_lock(&mutex_pendientes_memory);
    list_add(procesos_pendientes_memory, pcb0);
    pthread_mutex_unlock(&mutex_pendientes_memory);
}

void *planificador_largo_plazo(void* arg) {
    while(1) {
        sem_wait(&sem_hayNew);
        if (bsod_activo) return NULL;

        t_pcb* pcb = pop_cola_mutex(cola_new);
        mover_a_ready_frente_cmn(pcb); // <-- reemplazar cambiar_estado(pcb, cola_ready)
        // sem_post(&sem_hayReady) ya no va acá, lo hace mover_a_ready_frente_cmn internamente
    }
    return NULL;
}

void *planificador_corto_plazo(void* config) {
    char* algoritmo = config_get_string_value(config, "PLANIFICATION_ALGORITHM");
    int quantum = config_get_int_value(config, "RR_QUANTUM");

    int algorithm_type;
    if (strcmp(algoritmo, "FIFO") == 0) {
        algorithm_type = ALGORITMO_FIFO;
    }
    else if (strcmp(algoritmo, "RR") == 0) algorithm_type = ALGORITMO_RR;
    else if (strcmp(algoritmo, "CMN") == 0) algorithm_type = ALGORITMO_CMN;
    else { loggear_error(logger, &mutex_logger, "Tipo inválido de algoritmo"); exit(EXIT_FAILURE); }

    switch(algorithm_type) {
        case ALGORITMO_FIFO: {
            planificar_por_fifo();
            break;
        }
        case ALGORITMO_RR: {
            planificar_por_rr(quantum);
            break;
        }
        case ALGORITMO_CMN: {
            inicializar_colas_cmn(config); // <-- agregar esto
            planificar_por_cmn();
            break;
        }
        default:
            loggear_warning(logger, &mutex_logger, "Algoritmo invalido");
    }

    return NULL;
}

void planificar_por_fifo() {
    while (1) {
        sem_wait(&sem_hayReady);
        if (bsod_activo) return;
        sem_wait(&sem_cpusDisponibles);
        if (bsod_activo) return;

        t_pcb* proceso = pop_cola_mutex(cola_ready);
        t_cpu_scheduler* cpu = pop_cola_mutex(cola_cpus_libres);

        // FIX 4: chequear que pop no devolvió NULL por cola vacía o race condition
        if (!proceso || !cpu) {
            loggear_error(logger, &mutex_logger, "[FIFO] proceso o cpu NULL al desencolar");
            if (proceso) push_cola_mutex(cola_ready, proceso);
            if (cpu) push_cola_mutex(cola_cpus_libres, cpu);
            continue;
        }

        cpu->pid_actual = proceso->id;  
        cambiar_estado(proceso, cola_execute);
        enviar_a_cpu(proceso, cpu);
    }
}

void planificar_por_rr(int quantum_ms) {
    while (1) {
        sem_wait(&sem_hayReady);
        if (bsod_activo) return;
        sem_wait(&sem_cpusDisponibles);
        if (bsod_activo) return;

        t_pcb* proceso = pop_cola_mutex(cola_ready);
        t_cpu_scheduler* cpu = pop_cola_mutex(cola_cpus_libres);

        // FIX 4: mismo chequeo que en FIFO
        if (!proceso || !cpu) {
            loggear_error(logger, &mutex_logger, "[RR] proceso o cpu NULL al desencolar");
            if (proceso) push_cola_mutex(cola_ready, proceso);
            if (cpu) push_cola_mutex(cola_cpus_libres, cpu);
            continue;
        }

        cpu->pid_actual = proceso->id;   
        cambiar_estado(proceso, cola_execute);
        enviar_a_cpu_rr(proceso, cpu, quantum_ms);
    }
}

void* hilo_timer(void* arg) {
    t_timer_args* args = (t_timer_args*) arg;
    usleep(args->quantum_ms * 1000);

    t_pcb* pcb = args->pcb;

    // si el proceso ya terminó o salió de EXEC -> cancelar timer
    if (pcb == NULL ||
        pcb->estadoActual != ESTADO_EXEC) {

        free(args);
        return NULL;
    }

    loggear_info(logger, &mutex_logger,
             "[TIMER] PID=%u - socket_interrupciones=%d",
             pcb->id,
             args->socket_interrupciones);

    uint32_t pid = pcb->id;
    t_paquete* p = crear_paquete();
    p->codigo_operacion = OP_INTERRUPTION;
    uint32_t motivo = OP_INT_QUANTUM;
    agregar_a_paquete(p, &motivo, sizeof(uint32_t));
    agregar_a_paquete(p, &pid, sizeof(uint32_t));
    loggear_info(logger, &mutex_logger,
             "## (%u) - Debe ser desalojado por fin de quantum",
             pid);
    enviar_paquete(p, args->socket_interrupciones);
    eliminar_paquete(p);
    free(args);

    return NULL;
}

void enviar_a_cpu_rr(t_pcb* pcb, t_cpu_scheduler* cpu, int quantum_ms) {

    loggear_info(logger, &mutex_logger, "[RR] PID=%u | socket_peticiones=%d | socket_interrupciones=%d",
             pcb->id,
             cpu->socket_peticiones,
             cpu->socket_interrupciones);

    while(sem_trywait(&pcb->sem_cancelado) == 0);
    cpu->estaOcupada = true;

    t_timer_args* args = malloc(sizeof(t_timer_args));
    args->pcb = pcb;
    args->socket_peticiones = cpu->socket_peticiones;
    args->socket_interrupciones = cpu->socket_interrupciones;
    args->quantum_ms = quantum_ms;

    pthread_t tid;
    pthread_create(&tid, NULL, hilo_timer, args);
    pthread_detach(tid);

    t_paquete* p = crear_paquete();
    p->codigo_operacion = OP_ENVIAR_PID;
    agregar_a_paquete(p, &pcb->id, sizeof(uint32_t));
    enviar_paquete(p, args->socket_peticiones);
    eliminar_paquete(p);
}

void enviar_a_cpu(t_pcb* pcb, t_cpu_scheduler* cpu) {
    sem_post(&pcb->sem_cancelado);
    
    cpu->estaOcupada = true;

    t_paquete* p = crear_paquete();
    p->codigo_operacion = OP_ENVIAR_PID;
    agregar_a_paquete(p, &pcb->id, sizeof(uint32_t));
    enviar_paquete(p, cpu->socket_peticiones);
    eliminar_paquete(p);
}

void sacar_pcb_de_cola(t_cola_mutex* cola, t_pcb* pcb) {
    if (!cola || !pcb) return;

    pthread_mutex_lock(&cola->mutex);

    t_list* elementos = cola->cola->elements;

    int tamanio = list_size(elementos);

    for (int i = 0; i < tamanio; i++) {
        if (list_get(elementos, i) == pcb) {
            list_remove(elementos, i);
            break;
        }
    }

    pthread_mutex_unlock(&cola->mutex);
}

void cambiar_estado(t_pcb* proceso, t_cola_mutex* cola_destino) {
    t_cola_mutex* cola_origen = obtener_cola_por_estado(proceso->estadoActual);

    if (cola_origen && cola_origen != cola_destino) {
        sacar_pcb_de_cola(cola_origen, proceso);
    }

    loggear_info(logger, &mutex_logger, "## (%d) Pasa del estado %s al estado %s",
        proceso->id,
        estado_a_string(proceso->estadoActual),
        estado_a_string(cola_destino->tipo_estado));

    proceso->estadoActual = cola_destino->tipo_estado;
    push_cola_mutex(cola_destino, proceso);

    if (cola_destino->tipo_estado == ESTADO_BLOCK) {
        notificar_bloqueo_a_memory(proceso->id);
    }
}

void notificar_bloqueo_a_memory(uint32_t pid) {
    t_paquete* p = crear_paquete();
    p->codigo_operacion = OP_BLOQUEAR_PROCESO;
    agregar_a_paquete(p, &pid, sizeof(uint32_t));
    pthread_mutex_lock(&mutex_socket_memory);
    enviar_paquete(p, socket_memory_peticiones);
    pthread_mutex_unlock(&mutex_socket_memory);
    eliminar_paquete(p);
}

t_cola_mutex* inicializar_cola_mutex() {
    t_cola_mutex* cola_mutex = malloc(sizeof(t_cola_mutex));
    cola_mutex->cola = queue_create();
    pthread_mutex_init(&(cola_mutex->mutex), NULL);
    return cola_mutex;
}

void push_cola_mutex(t_cola_mutex* cola_mutex, void* info) {
    pthread_mutex_lock(&(cola_mutex->mutex));
    queue_push(cola_mutex->cola, info);
    pthread_mutex_unlock(&(cola_mutex->mutex));
}

void* pop_cola_mutex(t_cola_mutex* cola_mutex) {

    if (!cola_mutex || !cola_mutex->cola) {
        loggear_error(logger, &mutex_logger, "cola_mutex NULL");
        return NULL;
    }

    pthread_mutex_lock(&(cola_mutex->mutex));

    if (queue_is_empty(cola_mutex->cola)) {
        pthread_mutex_unlock(&(cola_mutex->mutex));
        return NULL;
    }

    void* info = queue_pop(cola_mutex->cola);

    pthread_mutex_unlock(&(cola_mutex->mutex));
    return info;
}

void inicializar_colas() {
    cola_new = inicializar_cola_mutex();
    cola_new->tipo_estado = ESTADO_NEW;

    cola_ready = inicializar_cola_mutex();
    cola_ready->tipo_estado = ESTADO_READY;

    cola_execute = inicializar_cola_mutex();
    cola_execute->tipo_estado = ESTADO_EXEC;

    cola_exit = inicializar_cola_mutex();
    cola_exit->tipo_estado = ESTADO_EXIT;

    cola_block = inicializar_cola_mutex();
    cola_block->tipo_estado = ESTADO_BLOCK;

    cola_cpus_libres = inicializar_cola_mutex();
}

void iniciarSemaforos() {
    sem_init(&sem_hayReady,       0, 0);
    sem_init(&sem_cpusDisponibles, 0, 0);
    sem_init(&sem_hayNew,          0, 0);
    sem_init(&sem_hayExit,         0, 0);  // FIX 5: inicializar sem_hayExit
    sem_init(&sem_timer,           0, 0);
    sem_init(&sem_cpus_terminadas, 0, 0);  // FIX 6: inicializar acá en lugar de dentro de manejar_bsod
    sem_init(&sem_hayReady_cmn, 0, 0);
}

void destruir_cola_mutex(t_cola_mutex* cola) {
    if (!cola) return;
    pthread_mutex_lock(&cola->mutex);         
    queue_destroy_and_destroy_elements(cola->cola, destruir_pcb);
    pthread_mutex_unlock(&cola->mutex);         
    pthread_mutex_destroy(&cola->mutex);
    free(cola);
}

void destruir_cola_mutex_sin_elementos(t_cola_mutex* cola) {
    if (!cola) return;
    queue_destroy(cola->cola);
    pthread_mutex_destroy(&cola->mutex);
    free(cola);
}

void liberar_colas() {

    sem_post(&sem_hayNew);
    sem_post(&sem_hayReady);
    sem_post(&sem_cpusDisponibles);
    if (colas_cmn) sem_post(&sem_hayReady_cmn); // despertar el PCP si está bloqueado

    pthread_join(hilo_plp, NULL);
    pthread_join(hilo_pcp, NULL);

    destruir_cola_mutex(cola_new);
    destruir_cola_mutex(cola_ready);
    destruir_cola_mutex(cola_execute);
    destruir_cola_mutex_sin_elementos(cola_cpus_libres);
    destruir_cola_mutex(cola_exit);
    destruir_cola_mutex(cola_block);

    sem_destroy(&sem_hayReady);
    sem_destroy(&sem_cpusDisponibles);
    sem_destroy(&sem_hayNew);
    sem_destroy(&sem_hayExit);
    sem_destroy(&sem_timer);
    sem_destroy(&sem_cpus_terminadas);

    cola_new = cola_ready = cola_execute = cola_cpus_libres = cola_exit = cola_block = NULL;

    if (io_stdin) {
        list_destroy_and_destroy_elements(io_stdin, free);
        io_stdin = NULL;
    }

    if (colas_cmn) {
        for (int i = 0; i < cantidad_colas_cmn; i++) {
            destruir_cola_mutex(colas_cmn[i]->cola);
            free(colas_cmn[i]);
        }
        free(colas_cmn);
        colas_cmn = NULL;
        sem_destroy(&sem_hayReady_cmn);
    }
}

void manejar_bsod(int socket) {
    pthread_mutex_lock(&mutex_bsod);
    if (bsod_activo) {
        pthread_mutex_unlock(&mutex_bsod);
        return;
    }
    bsod_activo = 1;
    pthread_mutex_unlock(&mutex_bsod);

    pthread_mutex_lock(&mutexCPUsConectados);
    int cantidad = list_size(listaCPUsConectados);
    // FIX 6: ya no se inicializa sem_cpus_terminadas acá porque se hizo en iniciarSemaforos

    for (int i = 0; i < cantidad; i++) {
        t_cpu_scheduler* cpu = list_get(listaCPUsConectados, i);
        t_paquete* p = crear_paquete();
        p->codigo_operacion = OP_INTERRUPTION;
        uint32_t motivo = OP_INT_BSOD;
        uint32_t pid = 68; //provisorio
        agregar_a_paquete(p, &motivo, sizeof(uint32_t));
        agregar_a_paquete(p, &pid,    sizeof(uint32_t));
        enviar_paquete(p, cpu->socket_interrupciones);
        eliminar_paquete(p);
    }
    pthread_mutex_unlock(&mutexCPUsConectados);

    for (int i = 0; i < cantidad; i++) {
        sem_wait(&sem_cpus_terminadas);
    }

    finalizar_todos_los_procesos(socket);

    loggear_info(logger, &mutex_logger, "Kernel Scheduler finalizando por BSOD");
    exit(EXIT_SUCCESS);
}

void finalizar_todos_los_procesos(int socket) {
    t_pcb* pcb;
    char* algoritmo = config_get_string_value(cfg, "PLANIFICATION_ALGORITHM");

    while (!queue_is_empty(cola_execute->cola)) {
        pcb = pop_cola_mutex(cola_execute);
        finalizar_proceso(pcb, socket);
    }

    if (strcmp(algoritmo, "CMN") == 0) {
        for (int i = 0; i < cantidad_colas_cmn; i++) {
            while (!queue_is_empty(colas_cmn[i]->cola->cola)) {
                pcb = pop_cola_mutex(colas_cmn[i]->cola);
                finalizar_proceso(pcb, socket);
            }
        }
    } else {
        while (!queue_is_empty(cola_ready->cola)) {
            pcb = pop_cola_mutex(cola_ready);
            finalizar_proceso(pcb, socket);
        }
    }

    while (!queue_is_empty(cola_new->cola)) {
        pcb = pop_cola_mutex(cola_new);
        finalizar_proceso(pcb, socket);
    }

    while (!queue_is_empty(cola_block->cola)) {
        pcb = pop_cola_mutex(cola_block);
        finalizar_proceso(pcb, socket);
    }
}

void finalizar_proceso(t_pcb* pcb, int socket) {
    // FIX 7: mover a EXIT y notificar a memory ANTES de hacer free(pcb)
    // para evitar que otro hilo busque el pcb y acceda a memoria liberada
    t_paquete* p = crear_paquete();
    p->codigo_operacion = OP_FINALIZAR_PROCESO;
    agregar_a_paquete(p, &pcb->id, sizeof(uint32_t));
    enviar_paquete(p, socket);
    eliminar_paquete(p);

    loggear_info(logger, &mutex_logger, "## (%d) finalizó su ejecución con motivo de BSOD", pcb->id);

    // Sacar de su cola actual sin meterlo en exit (ya que después hacemos free)
    t_cola_mutex* cola_origen = obtener_cola_por_estado(pcb->estadoActual);
    if (cola_origen) {
        sacar_pcb_de_cola(cola_origen, pcb);
    }

    if (pcb->estadoActual == ESTADO_READY && colas_cmn != NULL) {
        sacar_pcb_de_ready_cmn(pcb);
    } else {
        t_cola_mutex* cola_origen = obtener_cola_por_estado(pcb->estadoActual);
        if (cola_origen) sacar_pcb_de_cola(cola_origen, pcb);
    }

    // FIX 7: primero marcar como EXIT, luego free — así buscar_pcb_por_pid
    // no lo encuentra más antes del free
    pcb->estadoActual = ESTADO_EXIT;
    sem_post(&pcb->sem_cancelado);
    free(pcb);
}

t_cola_mutex* obtener_cola_por_estado(estado estado) {
    switch(estado) {
        case ESTADO_NEW:   return cola_new;
        case ESTADO_READY: return cola_ready;
        case ESTADO_EXEC:  return cola_execute;
        case ESTADO_EXIT:  return cola_exit;
        case ESTADO_BLOCK: return cola_block;
        default:
            loggear_error(logger, &mutex_logger, "Estado desconocido: %d", estado);
            return NULL;
    }
}

const char* estado_a_string(estado e) {
    switch(e) {
        case ESTADO_NEW:   return "NEW";
        case ESTADO_READY: return "READY";
        case ESTADO_EXEC:  return "EXEC";
        case ESTADO_EXIT:  return "EXIT";
        case ESTADO_BLOCK: return "BLOCK";
        default:           return "DESCONOCIDO";
    }
}

void destruir_pcb(void* ptr) {
    t_pcb* pcb = (t_pcb*) ptr;
    if (!pcb) return;
    sem_destroy(&pcb->sem_cancelado);
    free(pcb);
}

void planificar(const char* ruta_config, const char* path_proceso, int socket_memory) {

    t_config* config = config_create((char*)ruta_config);
    if(!config){ fprintf(stderr, "No pude abrir %s\n", ruta_config); exit(EXIT_FAILURE); }

    inicializar_planificacion(path_proceso, socket_memory);

    pthread_create(&hilo_plp, NULL, planificador_largo_plazo, NULL);
    pthread_create(&hilo_pcp, NULL, planificador_corto_plazo, (void*) config);
}

void enviar_path_proceso_a_memoria(const char* path, uint32_t id_proceso, int socket_memory) {
    loggear_info(logger, &mutex_logger, "Enviando proceso %u con path '%s' al Memory", id_proceso, path);
    t_paquete* paquete = crear_paquete();
    paquete->codigo_operacion = OP_ENVIAR_PROCESO_NUEVO;
    agregar_a_paquete(paquete, &id_proceso, sizeof(uint32_t));
    agregar_a_paquete(paquete, path, strlen(path) + 1);
    enviar_paquete(paquete, socket_memory);
    eliminar_paquete(paquete);
}

void replanificar(int pid) {
    t_pcb* pcb = buscar_pcb_por_pid(pid);
    if (pcb == NULL) return;
    mover_a_ready_frente_cmn(pcb); // <-- ídem
}

void inicializar_colas_cmn(t_config* config) {
    // config_get_array_value devuelve char** con los algoritmos
    char** algoritmos = config_get_array_value(config, "QUEUES_ALGORITHMS");
    int quantum = config_get_int_value(config, "RR_QUANTUM");

    // contar cuántos hay
    cantidad_colas_cmn = 0;
    while (algoritmos[cantidad_colas_cmn] != NULL)
        cantidad_colas_cmn++;

    colas_cmn = malloc(sizeof(t_cola_cmn*) * cantidad_colas_cmn);

    for (int i = 0; i < cantidad_colas_cmn; i++) {
        colas_cmn[i] = malloc(sizeof(t_cola_cmn));
        colas_cmn[i]->cola = inicializar_cola_mutex();
        colas_cmn[i]->cola->tipo_estado = ESTADO_READY; // todas son READY

        if (strcmp(algoritmos[i], "RR") == 0) {
            colas_cmn[i]->algoritmo  = ALGORITMO_RR;
            colas_cmn[i]->quantum_ms = quantum;
        } else {
            colas_cmn[i]->algoritmo  = ALGORITMO_FIFO;
            colas_cmn[i]->quantum_ms = 0;
        }
    }

    // liberar el array de strings de la config
    for (int i = 0; i < cantidad_colas_cmn; i++) free(algoritmos[i]);
    free(algoritmos);
}

void push_ready_cmn(t_pcb* pcb) {
    int prio = pcb->prioridadActual;

    // Validar que la prioridad esté en rango
    if (prio < 0 || prio >= cantidad_colas_cmn) {
        loggear_error(logger, &mutex_logger,
            "PID %d tiene prioridad %d fuera de rango (0-%d)",
            pcb->id, prio, cantidad_colas_cmn - 1);
        return;
    }

    push_cola_mutex(colas_cmn[prio]->cola, pcb);
    sem_post(&sem_hayReady_cmn);
}

void planificar_por_cmn() {
    bool preemption = strcmp(
        config_get_string_value(cfg, "QUEUE_PREEMPTION"), "TRUE") == 0;

    while (1) {
        sem_wait(&sem_hayReady_cmn);
        if (bsod_activo) return;
        sem_wait(&sem_cpusDisponibles);
        if (bsod_activo) return;

        // Buscar la cola de mayor prioridad con algo
        t_pcb* proceso = NULL;
        int nivel = -1;
        for (int i = 0; i < cantidad_colas_cmn; i++) {
            pthread_mutex_lock(&colas_cmn[i]->cola->mutex);
            bool vacia = queue_is_empty(colas_cmn[i]->cola->cola);
            pthread_mutex_unlock(&colas_cmn[i]->cola->mutex);
            if (!vacia) { nivel = i; break; }
        }

        if (nivel == -1) continue; // no debería pasar
        proceso = pop_cola_mutex(colas_cmn[nivel]->cola);

        t_cpu_scheduler* cpu = pop_cola_mutex(cola_cpus_libres);
        if (!proceso || !cpu) {
            if (proceso) push_cola_mutex(colas_cmn[nivel]->cola, proceso);
            if (cpu) push_cola_mutex(cola_cpus_libres, cpu);
            continue;
        }
        cpu->pid_actual = proceso->id; 
        cambiar_estado(proceso, cola_execute);

        if (colas_cmn[nivel]->algoritmo == ALGORITMO_RR)
            enviar_a_cpu_rr(proceso, cpu, colas_cmn[nivel]->quantum_ms);
        else
            enviar_a_cpu(proceso, cpu);
    }
}

void interrumpir_proceso(t_pcb* pcb, uint32_t motivo) {
    pthread_mutex_lock(&mutexCPUsConectados);
    for (int i = 0; i < list_size(listaCPUsConectados); i++) {
        t_cpu_scheduler* cpu = list_get(listaCPUsConectados, i);
        if (!cpu->estaOcupada) continue;

        // Necesitás saber qué PID está ejecutando cada CPU
        // Si cpu tiene un campo pid_actual, lo usás acá:
        if (cpu->pid_actual != pcb->id) continue;

        t_paquete* p = crear_paquete();
        p->codigo_operacion = OP_INTERRUPTION;
        agregar_a_paquete(p, &motivo,  sizeof(uint32_t));
        agregar_a_paquete(p, &pcb->id, sizeof(uint32_t));
        enviar_paquete(p, cpu->socket_interrupciones);
        eliminar_paquete(p);
        break;
    }
    pthread_mutex_unlock(&mutexCPUsConectados);
}

void intentar_desalojo_cmn(t_pcb* pcb_nuevo) {
    bool preemption = strcmp(
        config_get_string_value(cfg, "QUEUE_PREEMPTION"), "TRUE") == 0;
    if (!preemption) return;

    // Buscar si hay algún proceso ejecutando con menor prioridad
    pthread_mutex_lock(&cola_execute->mutex);
    // iteramos la cola de execute (normalmente tiene 1 elemento por CPU)
    t_list* exec_list = cola_execute->cola->elements;
    for (int i = 0; i < list_size(exec_list); i++) {
        t_pcb* en_ejecucion = list_get(exec_list, i);
        if (en_ejecucion->prioridadActual > pcb_nuevo->prioridadActual) {
            // desalojar — mandar interrupción a su CPU
            pthread_mutex_unlock(&cola_execute->mutex);
            // buscar la cpu que tiene ese proceso y enviarle interrupción
            interrumpir_proceso(en_ejecucion, OP_INT_PREEMPTION);

            loggear_info(logger, &mutex_logger,
                "## (%d) Prioridad: %d - Desalojado por cola más prioritaria "
                "por el proceso %d con prioridad %d",
                en_ejecucion->id, en_ejecucion->prioridadActual,
                pcb_nuevo->id,    pcb_nuevo->prioridadActual);
            return;
        }
    }
    pthread_mutex_unlock(&cola_execute->mutex);
}

void sacar_pcb_de_ready_cmn(t_pcb* pcb) {
    for (int i = 0; i < cantidad_colas_cmn; i++) {
        pthread_mutex_lock(&colas_cmn[i]->cola->mutex);
        t_list* elementos = colas_cmn[i]->cola->cola->elements;
        for (int j = 0; j < list_size(elementos); j++) {
            if (list_get(elementos, j) == pcb) {
                list_remove(elementos, j);
                pthread_mutex_unlock(&colas_cmn[i]->cola->mutex);
                return;
            }
        }
        pthread_mutex_unlock(&colas_cmn[i]->cola->mutex);
    }
}

void push_front_cola_mutex(t_cola_mutex* cola, void* info) {
    pthread_mutex_lock(&cola->mutex);
    // list_add_in_index en posición 0 inserta al frente
    list_add_in_index(cola->cola->elements, 0, info);
    pthread_mutex_unlock(&cola->mutex);
}

void mover_a_ready_frente_cmn(t_pcb* pcb) {
    t_cola_mutex* cola_origen = obtener_cola_por_estado(pcb->estadoActual);
    if (cola_origen) sacar_pcb_de_cola(cola_origen, pcb);

    estado estado_anterior = pcb->estadoActual;
    pcb->estadoActual = ESTADO_READY;

    loggear_info(logger, &mutex_logger,
        "## (%d) Pasa del estado %s al estado READY (cola %d) [frente]",
        pcb->id, estado_a_string(estado_anterior), pcb->prioridadActual);

    int prio = pcb->prioridadActual;
    push_front_cola_mutex(colas_cmn[prio]->cola, pcb);
    sem_post(&sem_hayReady_cmn);
    // no llama a intentar_desalojo_cmn porque ya fue desalojado
}