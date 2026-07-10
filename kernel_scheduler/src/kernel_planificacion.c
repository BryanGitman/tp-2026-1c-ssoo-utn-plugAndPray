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
sem_t sem_contexto_actualizado;
sem_t sem_timer;
t_cola_mutex* cola_cpus_libres;
t_list* colaMutex;

volatile int bsod_activo = 0;
pthread_mutex_t mutex_bsod = PTHREAD_MUTEX_INITIALIZER;
sem_t sem_cpus_terminadas;

volatile int compactacion_activa = 0;
pthread_mutex_t mutex_compactacion = PTHREAD_MUTEX_INITIALIZER;
sem_t sem_cpus_desalojadas_compactacion;

static pthread_t hilo_plp;
static pthread_t hilo_pcp;

sem_t sem_hayReady_cmn;
t_cola_cmn** colas_cmn = NULL;
int cantidad_colas_cmn = 0;
static sem_t sem_colas_cmn_listas; // ← nuevo: sincroniza PLP con PCP

bool algoritmo_es_cmn = false;
bool preemption_habilitado = false;

t_cola_mutex* cola_susp_block;
t_cola_mutex* cola_susp_ready;

// --- Sincronización para la consulta de espacio en des-suspensión ---
pthread_mutex_t mutex_consulta_espacio = PTHREAD_MUTEX_INITIALIZER;
sem_t    sem_respuesta_espacio;
bool     respuesta_hay_espacio = false;
uint32_t pid_consulta_espacio_actual = 0;

pthread_mutex_t mutex_transicion_bloqueo = PTHREAD_MUTEX_INITIALIZER;

void mover_a_ready(t_pcb* pcb) {
    if (algoritmo_es_cmn) {
        t_cola_mutex* cola_origen = obtener_cola_por_estado(pcb->estadoActual);
        if (cola_origen) sacar_pcb_de_cola(cola_origen, pcb);

        estado estado_anterior = pcb->estadoActual;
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

    pthread_mutex_lock(&mutex_pendientes_memory);
    list_add(procesos_pendientes_memory, pcb0);
    pthread_mutex_unlock(&mutex_pendientes_memory);

    pthread_mutex_lock(&mutex_socket_memory);
    enviar_path_proceso_a_memoria(path_proceso0, pcb0->id, socket_memory);
    pthread_mutex_unlock(&mutex_socket_memory);
}

void *planificador_largo_plazo(void* arg) {
    // Leer cfg UNA sola vez, antes de que pueda ser destruido
    char* algoritmo = config_get_string_value(cfg, "PLANIFICATION_ALGORITHM");
    bool es_cmn = (strcmp(algoritmo, "CMN") == 0);

    if (es_cmn) {
        sem_wait(&sem_colas_cmn_listas);
    }

    while(1) {
        sem_wait(&sem_hayNew);
        if (bsod_activo) return NULL;

        t_pcb* pcb = pop_cola_mutex(cola_new);
        if (pcb == NULL) return NULL; // cola vacía al cerrar

        mover_a_ready(pcb);
    }
    return NULL;
}

void *planificador_corto_plazo(void* config) {
    char* algoritmo = config_get_string_value(config, "PLANIFICATION_ALGORITHM");
    int quantum = config_get_int_value(config, "RR_QUANTUM");

    int algorithm_type;
    if (strcmp(algoritmo, "FIFO") == 0)
        algorithm_type = ALGORITMO_FIFO;
    else if (strcmp(algoritmo, "RR") == 0)
        algorithm_type = ALGORITMO_RR;
    else if (strcmp(algoritmo, "CMN") == 0)
        algorithm_type = ALGORITMO_CMN;
    else { loggear_error(logger, &mutex_logger, "Tipo inválido de algoritmo"); exit(EXIT_FAILURE); }

    switch(algorithm_type) {
        case ALGORITMO_FIFO:
            planificar_por_fifo();
            break;
        case ALGORITMO_RR:
            planificar_por_rr(quantum);
            break;
        case ALGORITMO_CMN:
            inicializar_colas_cmn(config);
            planificar_por_cmn();
            break;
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

        if (!proceso || !cpu) {
            loggear_error(logger, &mutex_logger, "[FIFO] proceso o cpu NULL al desencolar");
            if (proceso) push_cola_mutex(cola_ready, proceso);
            if (cpu) push_cola_mutex(cola_cpus_libres, cpu);
            continue;
        }
        cpu->pid_actual = proceso->id;
        pthread_mutex_lock(&mutexCPUsConectados);
        cpu->estaOcupada = true;
        pthread_mutex_unlock(&mutexCPUsConectados);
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

        if (!proceso || !cpu) {
            loggear_error(logger, &mutex_logger, "[RR] proceso o cpu NULL al desencolar");
            if (proceso) push_cola_mutex(cola_ready, proceso);
            if (cpu) push_cola_mutex(cola_cpus_libres, cpu);
            continue;
        }

        cpu->pid_actual = proceso->id;
        pthread_mutex_lock(&mutexCPUsConectados);
        cpu->estaOcupada = true;
        pthread_mutex_unlock(&mutexCPUsConectados);
        cambiar_estado(proceso, cola_execute);
        enviar_a_cpu_rr(proceso, cpu, quantum_ms);
    }
}

void* hilo_timer(void* arg) {
    t_timer_args* args = (t_timer_args*) arg;
    usleep(args->quantum_ms * 1000);

    t_pcb* pcb = args->pcb;

    if (pcb == NULL || pcb->estadoActual != ESTADO_EXEC) {
        free(args);
        return NULL;
    }

    loggear_info(logger, &mutex_logger,
             "[TIMER] PID=%u - socket_interrupciones=%d",
             pcb->id, args->socket_interrupciones);

    uint32_t pid = pcb->id;
    t_paquete* p = crear_paquete();
    p->codigo_operacion = OP_INTERRUPTION;
    uint32_t motivo = OP_INT_QUANTUM;
    agregar_a_paquete(p, &motivo, sizeof(uint32_t));
    agregar_a_paquete(p, &pid, sizeof(uint32_t));
    loggear_info(logger, &mutex_logger, "## (%u) - Debe ser desalojado por fin de quantum", pid);
    enviar_paquete(p, args->socket_interrupciones);
    eliminar_paquete(p);
    free(args);

    return NULL;
}

void enviar_a_cpu_rr(t_pcb* pcb, t_cpu_scheduler* cpu, int quantum_ms) {
    loggear_info(logger, &mutex_logger, "[RR] PID=%u | socket_peticiones=%d | socket_interrupciones=%d",
             pcb->id, cpu->socket_peticiones, cpu->socket_interrupciones);

    while(sem_trywait(&pcb->sem_cancelado) == 0);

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
    // ← ya no va cpu->estaOcupada = true acá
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

    if (cola_origen && cola_origen != cola_destino)
        sacar_pcb_de_cola(cola_origen, proceso);

    loggear_info(logger, &mutex_logger, "## (%d) Pasa del estado %s al estado %s",
        proceso->id,
        estado_a_string(proceso->estadoActual),
        estado_a_string(cola_destino->tipo_estado));

    proceso->estadoActual = cola_destino->tipo_estado;
    push_cola_mutex(cola_destino, proceso);

    if (cola_destino->tipo_estado == ESTADO_BLOCK) {
        t_suspension_args* args = malloc(sizeof(t_suspension_args));
        args->pid = proceso->id;
        args->timeout_ms = config_get_int_value(cfg, "SUSPENSION_TIMEOUT"); // Asegurar que cfg sea accesible o pasar por parámetro
        args->generacion_esperada = proceso->generacion_bloqueo;

        pthread_t tid;
        pthread_create(&tid, NULL, hilo_timer_suspension, args);
        pthread_detach(tid);
    }
}

void notificar_bloqueo_a_memory(uint32_t pid) {
    t_paquete* p = crear_paquete();
    p->codigo_operacion = OP_SUSPENDER_PROCESO ;
    agregar_a_paquete(p, &pid, sizeof(uint32_t));
    pthread_mutex_lock(&mutex_socket_memory);
    enviar_paquete(p, socket_memory_peticiones);
    pthread_mutex_unlock(&mutex_socket_memory);
    eliminar_paquete(p);
}

// Le solicita a Kernel Memory que desuspenda al proceso <pid>. Es una llamada
// BLOQUEANTE y de UN SOLO PASO: se manda el pedido (OP_SOLICITAR_DESUSPENSION) por
// socket_memory_peticiones y se espera la respuesta (OP_RESPUESTA_ESPACIO_SUSPENDIDO),
// que llega de forma asincrónica al hilo atender_servidor_peticiones y se entrega acá
// mediante un semáforo + una "casilla" compartida (mismo patrón que pid_stdout_pendiente).
//
// A diferencia de una simple consulta, Kernel Memory no solo INFORMA si hay lugar:
// si el proceso entra sin compactar, Kernel Memory ya lo desuspende (reconstruye la
// tabla de segmentos desde SWAP) ANTES de contestar, y devuelve hay_espacio=1. Si
// hace falta compactar, Kernel Memory NO lo desuspende, dispara la compactación por
// su cuenta y devuelve hay_espacio=0.
//
// Según el resultado, quien llama a esta función es responsable de:
//   - hay_espacio=1 (true):  sacar al pcb de cola_susp_ready y pasarlo a READY.
//   - hay_espacio=0 (false): no hacer nada, el pcb queda en cola_susp_ready (se
//     reintentará más adelante, por ejemplo cuando termine la compactación).
//
// mutex_consulta_espacio serializa los pedidos: sólo puede haber UNO pendiente de
// respuesta a la vez (revisar_y_des_suspender los hace secuencialmente, una por
// proceso, así que no hay concurrencia real, pero el mutex lo deja explícito y a
// prueba de futuros cambios).
bool intentar_desuspender_proceso(uint32_t pid) {
    pthread_mutex_lock(&mutex_consulta_espacio);

    pid_consulta_espacio_actual = pid;

    // Vaciamos el semáforo por si quedó algún post "viejo" pendiente (defensivo)
    while (sem_trywait(&sem_respuesta_espacio) == 0);

    t_paquete* p = crear_paquete();
    p->codigo_operacion = OP_SOLICITAR_DESUSPENSION;
    agregar_a_paquete(p, &pid, sizeof(uint32_t));

    pthread_mutex_lock(&mutex_socket_memory);
    enviar_paquete(p, socket_memory_peticiones);
    pthread_mutex_unlock(&mutex_socket_memory);
    eliminar_paquete(p);

    loggear_info(logger, &mutex_logger,
        "## (%u) Solicitando des-suspensión a Kernel Memory", pid);

    // Bloquea hasta que atender_servidor_peticiones reciba OP_RESPUESTA_ESPACIO_SUSPENDIDO
    // y llame a recibir_respuesta_espacio_suspendido()
    sem_wait(&sem_respuesta_espacio);

    bool resultado = respuesta_hay_espacio;

    pthread_mutex_unlock(&mutex_consulta_espacio);
    return resultado;
}

// Llamada desde kernel_scheduler.c (case OP_RESPUESTA_ESPACIO_SUSPENDIDO) cuando
// llega la respuesta de Kernel Memory a un pedido hecho por
// intentar_desuspender_proceso().
void recibir_respuesta_espacio_suspendido(uint32_t pid, int hay_espacio) {
    if (pid != pid_consulta_espacio_actual) {
        loggear_warning(logger, &mutex_logger,
            "Respuesta de espacio para PID %u no coincide con la consulta pendiente (PID %u), se ignora",
            pid, pid_consulta_espacio_actual);
        return;
    }
    respuesta_hay_espacio = (hay_espacio != 0);
    sem_post(&sem_respuesta_espacio);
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
    
    cola_susp_block = inicializar_cola_mutex();
    cola_susp_block->tipo_estado = ESTADO_SUSP_BLOCK; // Asegurarse de tener el enum correspondiente

    cola_susp_ready = inicializar_cola_mutex();
    cola_susp_ready->tipo_estado = ESTADO_SUSP_READY;

    cola_cpus_libres = inicializar_cola_mutex();
}

void iniciarSemaforos() {
    sem_init(&sem_hayReady,          0, 0);
    sem_init(&sem_cpusDisponibles,   0, 0);
    sem_init(&sem_hayNew,            0, 0);
    sem_init(&sem_hayExit,           0, 0);
    sem_init(&sem_contexto_actualizado, 0, 0);
    sem_init(&sem_timer,             0, 0);
    sem_init(&sem_cpus_terminadas,   0, 0);
    sem_init(&sem_hayReady_cmn,      0, 0);
    sem_init(&sem_colas_cmn_listas,  0, 0); // ← nuevo
    sem_init(&sem_cpus_desalojadas_compactacion, 0, 0);
    sem_init(&sem_respuesta_espacio, 0, 0);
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
    if (colas_cmn) sem_post(&sem_hayReady_cmn);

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
    sem_destroy(&sem_colas_cmn_listas); // ← nuevo
    sem_destroy(&sem_cpus_desalojadas_compactacion);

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

    for (int i = 0; i < cantidad; i++) {
        t_cpu_scheduler* cpu = list_get(listaCPUsConectados, i);
        t_paquete* p = crear_paquete();
        p->codigo_operacion = OP_INTERRUPTION;
        uint32_t motivo = OP_INT_BSOD;
        uint32_t pid = 68;
        agregar_a_paquete(p, &motivo, sizeof(uint32_t));
        agregar_a_paquete(p, &pid,    sizeof(uint32_t));
        enviar_paquete(p, cpu->socket_interrupciones);
        eliminar_paquete(p);
    }
    pthread_mutex_unlock(&mutexCPUsConectados);

    for (int i = 0; i < cantidad; i++)
        sem_wait(&sem_cpus_terminadas);

    finalizar_todos_los_procesos(socket);

    int op = OP_FINALIZAR_TODOS_LOS_PROCESOS;
    send(socket_memory_peticiones, &op, sizeof(op), 0);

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
    t_paquete* p = crear_paquete();
    p->codigo_operacion = OP_FINALIZAR_PROCESO;
    agregar_a_paquete(p, &pcb->id, sizeof(uint32_t));
    enviar_paquete(p, socket);
    eliminar_paquete(p);

    loggear_info(logger, &mutex_logger, "## (%d) finalizó su ejecución con motivo de BSOD", pcb->id);

    if (pcb->estadoActual == ESTADO_READY && colas_cmn != NULL) {
        sacar_pcb_de_ready_cmn(pcb);
    } else {
        t_cola_mutex* cola_origen = obtener_cola_por_estado(pcb->estadoActual);
        if (cola_origen) sacar_pcb_de_cola(cola_origen, pcb);
    }

    pcb->estadoActual = ESTADO_EXIT;
    sem_post(&pcb->sem_cancelado);
    free(pcb);
}

t_cola_mutex* obtener_cola_por_estado(estado estado) {
    switch(estado) {
        case ESTADO_NEW:        return cola_new;
        case ESTADO_READY:      return cola_ready;
        case ESTADO_EXEC:       return cola_execute;
        case ESTADO_EXIT:       return cola_exit;
        case ESTADO_BLOCK:      return cola_block;
        case ESTADO_SUSP_BLOCK: return cola_susp_block;
        case ESTADO_SUSP_READY: return cola_susp_ready;
        default:
            loggear_error(logger, &mutex_logger, "Estado desconocido: %d", estado);
            return NULL;
    }
}

const char* estado_a_string(estado e) {
    switch(e) {
        case ESTADO_NEW:        return "NEW";
        case ESTADO_READY:      return "READY";
        case ESTADO_EXEC:       return "EXEC";
        case ESTADO_EXIT:       return "EXIT";
        case ESTADO_BLOCK:      return "BLOCK";
        case ESTADO_SUSP_BLOCK: return "SUSP_BLOCK";
        case ESTADO_SUSP_READY: return "SUSP_READY";
        default:                return "DESCONOCIDO";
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

    algoritmo_es_cmn = strcmp(config_get_string_value(config, "PLANIFICATION_ALGORITHM"), "CMN") == 0;
    preemption_habilitado = strcmp(config_get_string_value(config, "QUEUE_PREEMPTION"), "TRUE") == 0;

    inicializar_planificacion(path_proceso, socket_memory);
    pthread_create(&hilo_plp, NULL, planificador_largo_plazo, NULL);
    pthread_create(&hilo_pcp, NULL, planificador_corto_plazo, (void*) config);
}

void enviar_path_proceso_a_memoria(const char* path, uint32_t id_proceso, int socket_memory) {
    loggear_info(logger, &mutex_logger, "Enviando proceso %u con path '%s' al Memory", id_proceso, path);
    t_paquete* paquete = crear_paquete();
    paquete->codigo_operacion = OP_ENVIAR_PROCESO_NUEVO;
    agregar_a_paquete(paquete, &id_proceso, sizeof(uint32_t));
    agregar_a_paquete(paquete, (void*)path, strlen(path) + 1);
    enviar_paquete(paquete, socket_memory);
    eliminar_paquete(paquete);
}

void replanificar(int pid) {
    t_pcb* pcb = buscar_pcb_por_pid(pid);
    if (pcb == NULL) return;

    pthread_mutex_lock(&mutex_transicion_bloqueo);
    if (pcb->estadoActual == ESTADO_SUSP_BLOCK) {
        // La IO terminó pero sus segmentos siguen en SWAP: no puede ir a READY
        // directo (no tiene memoria asignada). Pasa a SUSP_READY y queda a la
        // espera de que revisar_y_des_suspender() le consiga lugar en memoria.

        cambiar_estado(pcb, cola_susp_ready);
        revisar_y_des_suspender();  
        pthread_mutex_unlock(&mutex_transicion_bloqueo);
        return;
    }

    mover_a_ready(pcb);  // mover_a_ready ya maneja CMN internamente
    pthread_mutex_unlock(&mutex_transicion_bloqueo);
}


void inicializar_colas_cmn(t_config* config) {
    char** algoritmos = config_get_array_value(config, "QUEUES_ALGORITHMS");
    int quantum = config_get_int_value(config, "RR_QUANTUM");

    cantidad_colas_cmn = 0;
    while (algoritmos[cantidad_colas_cmn] != NULL)
        cantidad_colas_cmn++;

    colas_cmn = malloc(sizeof(t_cola_cmn*) * cantidad_colas_cmn);

    for (int i = 0; i < cantidad_colas_cmn; i++) {
        colas_cmn[i] = malloc(sizeof(t_cola_cmn));
        colas_cmn[i]->cola = inicializar_cola_mutex();
        colas_cmn[i]->cola->tipo_estado = ESTADO_READY;

        if (strcmp(algoritmos[i], "RR") == 0) {
            colas_cmn[i]->algoritmo  = ALGORITMO_RR;
            colas_cmn[i]->quantum_ms = quantum;
        } else {
            colas_cmn[i]->algoritmo  = ALGORITMO_FIFO;
            colas_cmn[i]->quantum_ms = 0;
        }
    }

    for (int i = 0; i < cantidad_colas_cmn; i++) free(algoritmos[i]);
    free(algoritmos);

    sem_post(&sem_colas_cmn_listas); // ← nuevo: avisar al PLP que puede arrancar
}

void push_ready_cmn(t_pcb* pcb) {
    int prio = pcb->prioridadActual;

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

    while (1) {
        sem_wait(&sem_hayReady_cmn);
        if (bsod_activo) return;
        sem_wait(&sem_cpusDisponibles);
        if (bsod_activo) return;

        t_pcb* proceso = NULL;
        int nivel = -1;
        for (int i = 0; i < cantidad_colas_cmn; i++) {
            pthread_mutex_lock(&colas_cmn[i]->cola->mutex);
            bool vacia = queue_is_empty(colas_cmn[i]->cola->cola);
            pthread_mutex_unlock(&colas_cmn[i]->cola->mutex);
            if (!vacia) { nivel = i; break; }
        }

        if (nivel == -1) {
            continue;
        }
        proceso = pop_cola_mutex(colas_cmn[nivel]->cola);

        t_cpu_scheduler* cpu = pop_cola_mutex(cola_cpus_libres);
        if (!proceso || !cpu) {
            if (proceso) push_cola_mutex(colas_cmn[nivel]->cola, proceso);
            if (cpu) push_cola_mutex(cola_cpus_libres, cpu);
            continue;
        }

        cpu->pid_actual = proceso->id;
        pthread_mutex_lock(&mutexCPUsConectados);
        cpu->estaOcupada = true;
        pthread_mutex_unlock(&mutexCPUsConectados);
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
    if (!preemption_habilitado) return;

    pthread_mutex_lock(&cola_execute->mutex);
    t_list* exec_list = cola_execute->cola->elements;
    for (int i = 0; i < list_size(exec_list); i++) {
        t_pcb* en_ejecucion = list_get(exec_list, i);
        if (en_ejecucion->prioridadActual > pcb_nuevo->prioridadActual) {
            pthread_mutex_unlock(&cola_execute->mutex);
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

void reposicionar_ready_cmn(t_pcb* pcb) {
    sacar_pcb_de_ready_cmn(pcb);

    int prioridad = pcb->prioridadActual;
    if (prioridad < 0 || prioridad >= cantidad_colas_cmn) {
        loggear_error(logger, &mutex_logger,
            "PID %d prioridad %d fuera de rango al reposicionar", pcb->id, prioridad);
        return;
    }
    push_cola_mutex(colas_cmn[prioridad]->cola, pcb);
}

void push_front_cola_mutex(t_cola_mutex* cola, void* info) {
    pthread_mutex_lock(&cola->mutex);
    list_add_in_index(cola->cola->elements, 0, info);
    pthread_mutex_unlock(&cola->mutex);
}

void mover_a_ready_frente_cmn(t_pcb* pcb) {
    if (colas_cmn == NULL) {
        // fallback para FIFO/RR
        cambiar_estado(pcb, cola_ready);
        sem_post(&sem_hayReady);
        return;
    }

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
}

// Mueve un proceso al FRENTE de la cola de READY que corresponda, sin importar
// el algoritmo de planificación configurado (FIFO, RR o CMN). Se usa para el
// caso "excepcional" de desalojo por compactación.
void mover_a_ready_frente(t_pcb* pcb) {
    if (algoritmo_es_cmn) {
        mover_a_ready_frente_cmn(pcb);
        return;
    }

    t_cola_mutex* cola_origen = obtener_cola_por_estado(pcb->estadoActual);
    if (cola_origen) sacar_pcb_de_cola(cola_origen, pcb);

    estado estado_anterior = pcb->estadoActual;
    pcb->estadoActual = ESTADO_READY;

    loggear_info(logger, &mutex_logger,
        "## (%d) Pasa del estado %s al estado READY [frente, por compactación]",
        pcb->id, estado_a_string(estado_anterior));

    push_front_cola_mutex(cola_ready, pcb);
    sem_post(&sem_hayReady);
}

// Se dispara cuando Kernel Memory avisa (OP_HAY_COMPACTACION) que necesita
// compactar la memoria. Desaloja únicamente las CPUs que están ocupadas,
// espera la confirmación de cada una y recién entonces le avisa a Kernel
// Memory que puede proseguir con la compactación (OP_CPU_DESALOJADAS).
void manejar_compactacion(int socket_memory_peticiones) {
    pthread_mutex_lock(&mutex_compactacion);
    if (compactacion_activa) {
        pthread_mutex_unlock(&mutex_compactacion);
        return;
    }
    compactacion_activa = 1;
    pthread_mutex_unlock(&mutex_compactacion);

    loggear_info(logger, &mutex_logger, "## Inicio de compactación");

    pthread_mutex_lock(&mutexCPUsConectados);
    int cantidad_total = list_size(listaCPUsConectados);
    int cantidad_a_desalojar = 0;

    for (int i = 0; i < cantidad_total; i++) {
        t_cpu_scheduler* cpu = list_get(listaCPUsConectados, i);
        if (!cpu->estaOcupada) continue; // sin proceso en ejecución, nada que desalojar

        t_paquete* p = crear_paquete();
        p->codigo_operacion = OP_INTERRUPTION;
        uint32_t motivo = OP_INT_COMPACTACION;
        uint32_t pid = cpu->pid_actual;
        agregar_a_paquete(p, &motivo, sizeof(uint32_t));
        agregar_a_paquete(p, &pid,    sizeof(uint32_t));
        enviar_paquete(p, cpu->socket_interrupciones);
        eliminar_paquete(p);

        cantidad_a_desalojar++;
    }
    pthread_mutex_unlock(&mutexCPUsConectados);

    for (int i = 0; i < cantidad_a_desalojar; i++)
        sem_wait(&sem_cpus_desalojadas_compactacion);

    pthread_mutex_lock(&mutex_socket_memory);
    int op = OP_CPU_DESALOJADAS;
    send(socket_memory_peticiones, &op, sizeof(op), 0);
    pthread_mutex_unlock(&mutex_socket_memory);

    loggear_info(logger, &mutex_logger,
        "Kernel Scheduler notifica a Kernel Memory que las %d CPU(s) ocupadas fueron desalojadas por compactación",
        cantidad_a_desalojar);

    pthread_mutex_lock(&mutex_compactacion);
    compactacion_activa = 0;
    pthread_mutex_unlock(&mutex_compactacion);
}

void* hilo_timer_suspension(void* arg) {
    t_suspension_args* args = (t_suspension_args*) arg;
    
    // Esperamos el tiempo de la configuración convertido a microsegundos
    usleep(args->timeout_ms * 1000);
    
    t_pcb* pcb = buscar_pcb_por_pid(args->pid);
    pthread_mutex_lock(&mutex_transicion_bloqueo);
    // CRITICAL: Validar que el proceso siga vivo y continúe bloqueado en la cola normal
    if (pcb != NULL
        && pcb->estadoActual == ESTADO_BLOCK
        && pcb->generacion_bloqueo == args->generacion_esperada) {
        loggear_info(logger, &mutex_logger, "## (%u) [%d ms] de bloqueo alcanzado. Pasando a SUSP_BLOCK", pcb->id, args->timeout_ms);
        
        // Lo movemos de la cola BLOCK a SUSP_BLOCK
        cambiar_estado(pcb, cola_susp_block);

        // NOTIFICAR A KERNEL MEMORY: Pura segmentación, hay que pasar los segmentos a SWAP
        // Modificar tu función existente o asegurar que mande OP_SUSPENDER_PROCESO
        notificar_bloqueo_a_memory(pcb->id); 
    }
    pthread_mutex_unlock(&mutex_transicion_bloqueo);
    free(args);
    return NULL;
}

// Función auxiliar para ordenar por prioridad y luego por antigüedad
bool criterio_des_suspension(void* a, void* b) {
    t_pcb* pcb_a = (t_pcb*) a;
    t_pcb* pcb_b = (t_pcb*) b;
    if (pcb_a->prioridadActual == pcb_b->prioridadActual) {
        // Asumiendo que tenés un campo temporal o que el orden de la lista refleja antigüedad
        return true; 
    }
    return pcb_a->prioridadActual < pcb_b->prioridadActual; // Menor número = Mayor prioridad
}

void revisar_y_des_suspender() {
    // 1. Consolidar todos los suspendidos en una lista temporal para evaluarlos ordenadamente
    t_list* suspendidos_evaluar = list_create();
    
    pthread_mutex_lock(&cola_susp_block->mutex);
    list_add_all(suspendidos_evaluar, cola_susp_block->cola->elements);
    pthread_mutex_unlock(&cola_susp_block->mutex);
    
    pthread_mutex_lock(&cola_susp_ready->mutex);
    list_add_all(suspendidos_evaluar, cola_susp_ready->cola->elements);
    pthread_mutex_unlock(&cola_susp_ready->mutex);
    
    list_sort(suspendidos_evaluar, criterio_des_suspension);
    
    for (int i = 0; i < list_size(suspendidos_evaluar); i++) {
            t_pcb* pcb = list_get(suspendidos_evaluar, i);

            // Mientras siga en SUSP_BLOCK la IO no terminó: no tiene sentido pedirle
            // memoria a Kernel Memory todavía (eso pasa recién en SUSP_READY, ver
            // replanificar() para la transición SUSP_BLOCK -> SUSP_READY).
            if (pcb->estadoActual != ESTADO_SUSP_READY) continue;

            // 2. Pedirle a Kernel Memory que lo desuspenda. Kernel Memory decide:
            //    - Si entra sin compactar: lo desuspende de una y responde que sí
            //      (hay_espacio=1) -> acá lo pasamos de SUSP_READY a READY.
            //    - Si hace falta compactar: no lo desuspende, dispara la
            //      compactación y responde que no (hay_espacio=0) -> el proceso
            //      queda tal cual en cola_susp_ready, se reintentará más adelante
            //      (por ejemplo, al recibir OP_COMPACTACION_FINALIZADA).
            if (intentar_desuspender_proceso(pcb->id)) {
                sacar_pcb_de_cola(cola_susp_ready, pcb);
                mover_a_ready(pcb);

                loggear_info(logger, &mutex_logger,
                    "## (%u) Des-suspendido por Kernel Memory, pasa de SUSP_READY a READY", pcb->id);
            } else {
                loggear_info(logger, &mutex_logger,
                    "## (%u) Kernel Memory no pudo desuspenderlo sin compactar, permanece en SUSP_READY",
                    pcb->id);
            }

    }
    
    list_destroy(suspendidos_evaluar);
}