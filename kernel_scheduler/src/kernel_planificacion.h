#ifndef KERNEL_SCHEDULER_PLANIFICACION_H_
#define KERNEL_SCHEDULER_PLANIFICACION_H_

#include "utils/estructuras.h"
#include <signal.h>
#include <commons/config.h>
#include <commons/log.h>
#include <pthread.h>
#include <utils/protocolo.h>
#include <stdint.h>
#include <commons/collections/queue.h>
#include <kernel_scheduler_desconexion.h>

typedef enum {
    ESTADO_NEW,
    ESTADO_READY,
    ESTADO_EXEC,
    ESTADO_EXIT,
    ESTADO_BLOCK,
    ESTADO_SUSP_BLOCK,
    ESTADO_SUSP_READY,
} estado;
typedef struct {
    uint32_t id;
    uint32_t prioridadActual;
    uint32_t prioridadOriginal;
    estado estadoActual;
    sem_t sem_cancelado; // q el timer le pertenezca al proceso
    uint32_t generacion_bloqueo;
} t_pcb;
typedef enum {
    ALGORITMO_FIFO,
    ALGORITMO_RR,
    ALGORITMO_CMN,
} tipo_algoritmo;

typedef struct {
    t_pcb* pcb;
    int socket_interrupciones;
    int socket_peticiones; 
    int quantum_ms;
} t_timer_args;

typedef struct {
    t_queue* cola;
    pthread_mutex_t mutex;
    estado tipo_estado;
} t_cola_mutex;

typedef struct {
    t_cola_mutex* cola;
    tipo_algoritmo algoritmo;   // ALGORITMO_FIFO o ALGORITMO_RR
    int            quantum_ms;  // solo relevante si es RR
} t_cola_cmn;

// Estructura para el timer de suspensión de Mediano Plazo
typedef struct {
    uint32_t pid;
    int timeout_ms;
    uint32_t generacion_esperada;
} t_suspension_args;

extern t_cola_cmn** colas_cmn;
extern int          cantidad_colas_cmn;
extern sem_t        sem_hayReady_cmn;

extern volatile int compactacion_activa;
extern pthread_mutex_t mutex_compactacion;
extern sem_t sem_cpus_desalojadas_compactacion;

extern t_cola_mutex* cola_cpus_libres;
extern sem_t sem_cpusDisponibles;
extern t_config* cfg;
extern int socket_memory_avisos;
extern int socket_memory_peticiones;
extern volatile int bsod_activo;
extern pthread_mutex_t mutex_bsod;
extern sem_t sem_cpus_terminadas;

extern t_cola_mutex* cola_new;
extern t_cola_mutex* cola_exit;
extern t_cola_mutex* cola_block;
extern t_cola_mutex* cola_ready;
extern t_cola_mutex* cola_execute;
extern t_cola_mutex* cola_susp_block;
extern t_cola_mutex* cola_susp_ready;

extern sem_t sem_hayNew;
extern sem_t sem_hayReady;
extern sem_t sem_contexto_actualizado;

extern t_list* colaMutex;
extern t_list* io_stdin;

extern pthread_mutex_t mutex_socket_memory;
extern t_list*          procesos_pendientes_memory;
extern pthread_mutex_t  mutex_pendientes_memory;

extern bool algoritmo_es_cmn;
extern bool preemption_habilitado;

extern pthread_mutex_t mutex_transicion_bloqueo;
// --- Sincronización para la consulta de espacio en des-suspensión (mediano plazo) ---
// Como socket_memory_peticiones es asincrónico (la respuesta la procesa el hilo
// atender_servidor_peticiones y no quien hizo el pedido), usamos un semáforo +
// una "casilla" compartida para bloquear a quien pregunta hasta tener la respuesta.
extern pthread_mutex_t mutex_consulta_espacio;
extern sem_t sem_respuesta_espacio;
extern bool  respuesta_hay_espacio;
extern uint32_t pid_consulta_espacio_actual;

void inicializar_planificacion(const char* path_proceso0, int socket_memory);
void *planificador_largo_plazo(void* arg);
void *planificador_corto_plazo(void* config);
void planificar(const char* config, const char* path_proceso, int socket_memory);
t_cola_mutex* inicializar_cola_mutex();
void push_cola_mutex(t_cola_mutex* cola_mutex , void* info);
void* pop_cola_mutex(t_cola_mutex* cola_mutex);
void planificar_por_fifo();
void enviar_a_cpu(t_pcb* pcb, t_cpu_scheduler* cpu);
void cambiar_estado(t_pcb* proceso, t_cola_mutex* cola_destino);
void inicializar_colas();
void iniciarSemaforos();
void destruir_cola_mutex(t_cola_mutex* cola);
void liberar_colas();
void manejar_bsod(int socket);
void finalizar_todos_los_procesos(int socket);
t_cola_mutex* obtener_cola_por_estado(estado estado);
void finalizar_proceso(t_pcb* pcb, int socket);
const char* estado_a_string(estado e);
void planificar_por_rr();
void enviar_a_cpu_rr(t_pcb* pcb, t_cpu_scheduler* cpu, int quantum_ms);
void enviar_path_proceso_a_memoria(const char* path, uint32_t id_proceso, int socket_memory);
void replanificar(int pid);
const char* syscall_a_string(tipo_instruccion tipo);
void* hilo_timer(void* arg);
void destruir_pcb(void* ptr);
void intentar_desalojo_cmn(t_pcb* pcb_nuevo);
void planificar_por_cmn();
void push_ready_cmn(t_pcb* pcb);
void inicializar_colas_cmn(t_config* config);
void sacar_pcb_de_ready_cmn(t_pcb* pcb);
void mover_a_ready_frente_cmn(t_pcb* pcb); 
void push_front_cola_mutex(t_cola_mutex* cola, void* info); 
void mover_a_ready(t_pcb* pcb);
void sacar_pcb_de_cola(t_cola_mutex* cola, t_pcb* pcb);
void notificar_bloqueo_a_memory(uint32_t pid);
void manejar_compactacion(int socket_memory_peticiones);
void mover_a_ready_frente(t_pcb* pcb);
void revisar_y_des_suspender();
bool criterio_des_suspension(void* a, void* b);
void* hilo_timer_suspension(void* arg);

// Mediano plazo: pedido de des-suspensión a Kernel Memory
// Es un único pedido bloqueante (OP_SOLICITAR_DESUSPENSION): Kernel Memory decide
// si el proceso entra sin compactar y, en ese caso, YA lo deja desuspendido antes
// de contestar. Si hace falta compactar, no lo desuspende y avisa con hay_espacio=0
// (dispara la compactación en paralelo y el Scheduler reintentará más tarde, al
// recibir OP_COMPACTACION_FINALIZADA).
bool intentar_desuspender_proceso(uint32_t pid);
void recibir_respuesta_espacio_suspendido(uint32_t pid, int hay_espacio); // llamado desde kernel_scheduler.c al recibir OP_RESPUESTA_ESPACIO_SUSPENDIDO

void reposicionar_ready_cmn(t_pcb* pcb); 
#endif //KERNEL_SCHEDULER_PLANIFICACION_H_