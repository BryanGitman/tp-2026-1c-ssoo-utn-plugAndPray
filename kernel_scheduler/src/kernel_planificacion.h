#include "utils/estructuras.h"
#include <signal.h>
#include <commons/config.h>
#include <commons/log.h>
#include <pthread.h>
#include <utils/protocolo.h>
#include <stdint.h>
#include <commons/collections/queue.h>

typedef struct {
    uint32_t id;
    uint32_t prioridadActual;
    uint32_t prioridadOriginal;
} t_pcb;
typedef enum {
    ALGORITMO_FIFO,
    ALGORITMO_RR,
    ALGORITMO_CMN,
} tipo_algoritmo;

typedef enum {
    ESTADO_NEW,
    ESTADO_READY,
    ESTADO_EXEC,
} estado;

typedef struct {
    t_queue* cola;
    pthread_mutex_t mutex;
    estado tipo_estado;
} t_cola_mutex;

extern t_cola_mutex* cola_cpus_libres;
extern sem_t sem_cpusDisponibles;
extern t_config* cfg;

void inicializar_planificacion(const char* path_proceso0);
void *planificador_largo_plazo(void* arg);
void *planificador_corto_plazo(void* config);
void planificar(const char* config, const char* path_proceso);
t_cola_mutex* inicializar_cola_mutex();
void push_cola_mutex(t_cola_mutex* cola_mutex , void* info);
void* pop_cola_mutex(t_cola_mutex* cola_mutex);
void planificar_por_fifo();
void enviar_a_cpu(t_pcb* pcb);
void cambiar_estado(t_pcb* proceso, t_cola_mutex* cola_destino, t_cola_mutex* cola_origen);
void inicializar_colas();
void iniciarSemaforos();
void destruir_cola_mutex(t_cola_mutex* cola);
void liberar_colas();