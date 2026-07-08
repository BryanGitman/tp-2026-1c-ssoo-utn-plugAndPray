// Biblioteca para guardar las estructuras y variables globales
#ifndef ESTRUCTURAS_H_
#define ESTRUCTURAS_H_

// Bibliotecas estandar
#include <pthread.h>
#include <semaphore.h>
#include <unistd.h>
#include <netdb.h>

// Bibliotecas commons
#include <commons/log.h>
#include <commons/config.h>
#include <commons/collections/list.h>
#include <commons/collections/dictionary.h>
#include <commons/collections/queue.h>

//Estructuras
struct io {
    int socket;
    uint32_t tipo;
    uint32_t id;

    // --- Estado de ocupación del dispositivo (1 solo pedido en vuelo a la vez) ---
    bool ocupado;                   // true desde que se despacha un pedido hasta que termina
    uint32_t pid_en_curso;          // PID que está siendo atendido (válido solo si ocupado==true)
    t_queue* cola_pendientes;       // pedidos (t_pedido_io*) esperando este dispositivo, FIFO
    pthread_mutex_t mutex_estado;   // protege ocupado, pid_en_curso, cola_pendientes y los envíos por 'socket'
};
typedef struct io t_io;

struct ioSTDIN {
    uint32_t pid;
    uint32_t tamanio;
    uint32_t direccion_fisica;
};
typedef struct ioSTDIN t_ioSTDIN;

// Pedido genérico en espera de un dispositivo de IO.
// Para SLEEP se reutiliza 'tamanio' como tiempo en milisegundos y 'dir_fisica' queda sin usar.
typedef struct {
    uint32_t pid;
    uint32_t dir_fisica;
    uint32_t tamanio;
} t_pedido_io;
struct cpu {
    int socket; // pensar ma;ana pq yo ya no puedo pensar :'v
    uint32_t id;
    bool estaOcupada;
};
typedef struct cpu t_cpu;

struct cpu_scheduler {
    int socket_peticiones;       // recibe PIDs, devuelve contexto
    int socket_interrupciones; // solo recibe OP_INTERRUPTION del scheduler
    uint32_t id;
    bool estaOcupada;
    uint32_t pid_actual;
    pthread_mutex_t mutex_registro;
    pthread_cond_t  cond_registro;
    bool ambos_sockets_registrados;
};
typedef struct cpu_scheduler t_cpu_scheduler;

struct stick {
    int socket;//es solo el de km-ms, cpu lo usa al recibir el contexto y lo cierra al devolverlo
    char* ip;
    char* puerto;
    uint32_t size;

    // --- Sincronización pedido/respuesta sobre el ÚNICO socket km-ms ---
    // Solo el hilo atender_cliente_stick puede hacer recv() sobre 'socket'.
    // Cualquier otro hilo que necesite la respuesta a un OP_LEER_STICK/
    // OP_ESCRIBIR_STICK se bloquea en 'sem_respuesta' en vez de leer el
    // socket, evitando que dos hilos compitan por los mismos bytes.
    sem_t sem_respuesta;             // posteado por atender_cliente_stick cuando llega la respuesta
    pthread_mutex_t mutex_respuesta; // protege los 3 campos de abajo
    int op_respuesta;                // opcode de la última respuesta recibida (OP_LEIDO/OP_ESCRITO)
    t_list* datos_respuesta;         // paquete (lista de campos) de la última respuesta recibida
    bool desconectado;                // true si el stick se cayó: despierta a quien esté esperando
};
typedef struct stick t_stick;

struct registros {
    uint32_t PC;
    uint8_t AX;
    uint8_t BX;
    uint8_t CX;
    uint8_t DX;
    uint32_t EAX;
    uint32_t EBX;
    uint32_t ECX;
    uint32_t EDX;
    uint32_t SI;
    uint32_t DI;
};
typedef struct registros t_registros;

struct segmento {
    uint32_t id;
    uint32_t base;
    uint32_t limite;
};
typedef struct segmento t_segmento;

struct contexto_ejecucion {
    uint32_t pid;
    t_registros* registros;
    t_list* tabla_segmentos; 
    uint32_t tam_max_segmento;
    t_list* tabla_sticks;
};
typedef struct contexto_ejecucion t_contexto_ejecucion;

typedef struct {
    char* nombre;
    int valor;
    uint32_t pid_duenio;       // ← NUEVO
    t_list* procesosBloqueados;
    pthread_mutex_t mutex;
} t_mutex;

typedef enum {
    INSTR_NOOP,
    INSTR_SET,
    INSTR_MOV_IN,
    INSTR_MOV_OUT,
    INSTR_SUM,
    INSTR_SUB,
    INSTR_JNZ,
    INSTR_COPY_MEM,
    
// Syscalls
    INSTR_MUTEX_CREATE,
    INSTR_MUTEX_LOCK,
    INSTR_MUTEX_UNLOCK,
    INSTR_MEM_ALLOC,
    INSTR_MEM_FREE,
    INSTR_SLEEP,
    INSTR_STDOUT,
    INSTR_STDIN,
    INSTR_INIT_PROC,
    INSTR_EXIT,
    INSTR_DESCONOCIDA
} tipo_instruccion;


#endif