#ifndef MANEJO_MEMORIA_H_
#define MANEJO_MEMORIA_H_
#include <pthread.h>
#include <semaphore.h>

#include "utils/estructuras.h"
#include "utils/hello.h"
#include "kernel_memory_fc.h"

extern t_list *tablaGeneralSegmentos;
extern pthread_mutex_t mutexTablaGeneralSegmentos;

extern t_list *tablaHuecosLibres;
extern pthread_mutex_t mutexTablaHuecosLibres;

extern t_list *tablaBloques;
extern pthread_mutex_t mutexTablaBloques;

struct segmentoMem {
    uint32_t pid;
    uint32_t id;
    uint32_t base;
    uint32_t limite;
};
typedef struct segmentoMem t_segmentoMem;

struct hueco {
    uint32_t base;
    uint32_t limite;
};
typedef struct hueco t_hueco;

struct bloque {
    uint32_t pid;
    uint32_t id; // del segmento
    t_list* bloques; //contiene el número de los bloques que ocupan el segment, puede ser que tam_seg>tam_bloque
};
typedef struct bloque t_bloque;

struct bloqueMem{
    uint32_t pid;
    t_list* segmentos_en_bloques; //t_bloque
};
typedef struct bloqueMem t_bloqueMem;

typedef enum {
    ALGORITMO_WORST_FIT,
    ALGORITMO_BEST_FIT,
} tipo_algoritmo;

extern sem_t sePuedeCompactar;
extern uint32_t tamanio_total_libre;
extern pthread_mutex_t mutexTamanioTotalLibre;

t_segmentoMem* buscar_segmentoMem_por_id(t_list* tabla_segmentos, uint32_t id_segmento, uint32_t pid);
t_hueco* buscar_hueco(t_list* tabla_huecos, uint32_t tamanio, uint32_t (*cond)(uint32_t, uint32_t));
bool ordenar_por_base(void* a, void* b);

void mem_alloc(t_contexto_ejecucion* contexto, uint32_t id_segmento, uint32_t tamanio, t_config* cfg);
void* compactar_memoria(int delay_compactacion);
void mover_segmento(t_segmentoMem* segmento, uint32_t nueva_base);
void actualizar_segmento_contexto(t_segmentoMem* segmento, uint32_t nueva_base);

void* leer_memoria(t_segmentoMem* segmento);
void escribir_memoria(t_segmentoMem* segmento, void* buffer);

void mem_free(t_contexto_ejecucion* contexto, uint32_t id_segmento);

#endif