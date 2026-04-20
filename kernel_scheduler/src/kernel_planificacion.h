#include "utils/estructuras.h"
#include <signal.h>
#include <commons/config.h>
#include <commons/log.h>
#include <pthread.h>
#include <utils/protocolo.h>
#include <stdint.h>

typedef struct {
    uint32_t id;
    uint32_t prioridadActual;
    uint32_t prioridadOriginal;
} t_pcb;

typedef enum {
    ESTADO_NEW,
    ESTADO_READY,
    ESTADO_SUSPEND_READY,
    ESTADO_BLOCKED,
    ESTADO_SUSPEND_BLOCKED,
    ESTADO_EXEC,
    ESTADO_EXIT,
} tipo_estado;

typedef struct {
    t_list *lista_pcb;
    tipo_estado tipo;
} estado; // segun su estado, hay una lista de PCBs en dicho estado

// globales
estado estado_new;
estado estado_ready;
estado estado_suspend_ready;
estado estado_blocked;
estado estado_suspend_blocked;
estado estado_exec;
estado estado_exit;

void inicializar_estados();

void inicializar_planificacion(const char* ruta_cfg,const char* path_proceso0);