#include <kernel_planificacion.h>
#include "utils/estructuras.h"

// globales
t_cola_mutex* cola_new;
t_cola_mutex* cola_ready;
t_cola_mutex* cola_execute;
sem_t sem_hayReady;
sem_t sem_cpusDisponibles;
sem_t sem_hayNew;
t_cola_mutex* cola_cpus_libres;

void inicializar_planificacion(const char* path_proceso0) { // creamos el proceso 0

    inicializar_colas();
    t_pcb* pcb0 = malloc(sizeof(t_pcb));
    pcb0->id                = 0;
    pcb0->prioridadOriginal = 0;
    pcb0->prioridadActual   = pcb0->prioridadOriginal; // no sabemos como manejar prioridades actualmente :'v

    push_cola_mutex(cola_new,pcb0);
    sem_post(&sem_hayNew); 
    log_info(logger, "## %d Se crea el proceso - Estado: NEW", pcb0->id);
}

void *planificador_largo_plazo(void* arg) {
    while(1) {

        //if(queue_is_empty(cola_new->cola))
        //    break; // en caso de que la cola este vacia
        sem_wait(&sem_hayNew);
        t_pcb* pcb = pop_cola_mutex(cola_new);
        cambiar_estado(pcb,cola_ready,cola_new);
        sem_post(&sem_hayReady); 
    }
    return NULL;
}

void *planificador_corto_plazo(void* config) {
    char* algoritmo = config_get_string_value(config, "PLANIFICATION_ALGORITHM");
    //char** colas_algoritmos = config_get_array_value(config, "QUEUES_ALGORITHMS");

    int algorithm_type;
    if (strcmp(algoritmo, "FIFO") == 0) {
        algorithm_type = ALGORITMO_FIFO;
    }
    else if (strcmp(algoritmo, "RR") == 0) algorithm_type = ALGORITMO_RR;
    else if (strcmp(algoritmo, "CMN") == 0)  algorithm_type = ALGORITMO_CMN;
    else { log_error(logger, "Tipo inválido de algoritmo"); exit(EXIT_FAILURE); }

    switch(algorithm_type) {
        case ALGORITMO_FIFO: {
            planificar_por_fifo();
            break;
        }
        case ALGORITMO_RR: {
            break;
        }
        case ALGORITMO_CMN: {
            break;
        }
        default:
            log_warning(logger, "Algoritmo invalido"); 
    }

    return NULL; //para evitar un warning de no retorno de la funcion
}

void planificar_por_fifo() {
    while (1) {
        t_pcb* proceso;
        sem_wait(&sem_hayReady);
        proceso = pop_cola_mutex(cola_ready);
        sem_wait(&sem_cpusDisponibles); // espero a que haya alguna cpu libre para poder enviarsela // cpu cuando me manda el pcb, significa q libero la cpu entonces tenemos q marcarla como cpu libre
        enviar_a_cpu(proceso);
        cambiar_estado(proceso,cola_execute,cola_ready);
    }
}

void enviar_a_cpu(t_pcb* pcb) {
    t_cpu* cpu = pop_cola_mutex(cola_cpus_libres);
    if (!cpu) return;

    t_paquete* p = crear_paquete();
    p->codigo_operacion = OP_ENVIAR_PCB;
    agregar_a_paquete(p, &pcb->id, sizeof(uint32_t));
    enviar_paquete(p, cpu->socket);
    eliminar_paquete(p);
}

void cambiar_estado(t_pcb* proceso, t_cola_mutex* cola_destino, t_cola_mutex* cola_origen) {
    push_cola_mutex(cola_destino,proceso);
    log_info(logger, "## (%d) Pasa del estado %d al estado %d”", proceso->id, cola_origen->tipo_estado, cola_destino->tipo_estado);
}

t_cola_mutex* inicializar_cola_mutex() {
    t_cola_mutex* cola_mutex = malloc(sizeof(t_cola_mutex));
    cola_mutex ->cola = queue_create();
    pthread_mutex_init(&(cola_mutex->mutex), NULL);
    return cola_mutex;
}

void push_cola_mutex(t_cola_mutex* cola_mutex , void* info) {
    pthread_mutex_lock(&(cola_mutex->mutex));
    queue_push(cola_mutex->cola, info);
    pthread_mutex_unlock(&(cola_mutex->mutex));
}

void* pop_cola_mutex(t_cola_mutex* cola_mutex ) {
    pthread_mutex_lock(&(cola_mutex->mutex));
    void* info = queue_pop(cola_mutex->cola);
    pthread_mutex_unlock(&(cola_mutex->mutex));
    return info;
}

void inicializar_colas() {
    cola_new = inicializar_cola_mutex();
    cola_ready = inicializar_cola_mutex();
    cola_execute = inicializar_cola_mutex();
    cola_cpus_libres = inicializar_cola_mutex();
}

void iniciarSemaforos() {
    sem_init(&sem_hayReady,0,0);
    sem_init(&sem_cpusDisponibles,0,0);
    sem_init(&sem_hayNew,0,0);
}

void destruir_cola_mutex(t_cola_mutex* cola) {
    if (!cola) return;
    queue_destroy_and_destroy_elements(cola->cola, free);
    pthread_mutex_destroy(&cola->mutex);
    free(cola);
}

void liberar_colas() {
    destruir_cola_mutex(cola_new);
    destruir_cola_mutex(cola_ready);
    destruir_cola_mutex(cola_execute);
    destruir_cola_mutex(cola_cpus_libres);

    cola_new = cola_ready = cola_execute = cola_cpus_libres = NULL;
}

void planificar(const char* ruta_config, const char* path_proceso) {

    t_config* config = config_create((char*)ruta_config);
    if(!config){ fprintf(stderr, "No pude abrir %s\n", ruta_config); exit(EXIT_FAILURE); }

    inicializar_planificacion(path_proceso); // se agrega el proceso inicial (0) a la cola new

    pthread_t hilo_plp, hilo_pcp;

    pthread_create(&hilo_plp,NULL, planificador_largo_plazo, NULL);
    pthread_create(&hilo_pcp,NULL, planificador_corto_plazo, config);

    pthread_detach(hilo_plp);
    pthread_detach(hilo_pcp);

    liberar_colas();
    config_destroy(config);
}