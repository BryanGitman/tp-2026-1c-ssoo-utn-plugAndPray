#ifndef MMU_H
#define MMU_H
#include <stdint.h>
#include <utils/estructuras.h>

struct stick_info {
    uint32_t stick_tam;   // tamaño en bytes de este stick
};
typedef struct stick_info t_stick_info;

typedef struct {
    uint32_t dir_fisica;
    uint32_t offset_stick;
    uint32_t id_stick;
    uint32_t size_en_este_stick;
} t_acceso_fisico;

uint32_t mmu_traducir_dl_df(uint32_t dir_logica, uint32_t tamanio, t_contexto_ejecucion* contexto);
t_list* mmu_traducir_df_definitiva(uint32_t dir_fisica, uint32_t tamanio, t_contexto_ejecucion* contexto);
void mmu_liberar_accesos(t_list* accesos);
uint32_t max(uint32_t a, uint32_t b);
uint32_t min(uint32_t a, uint32_t b);
void* leer_memoria(t_segmento* segmento, t_list* listaSticks, pthread_mutex_t* mutexListaSticks);
void escribir_memoria(t_segmento* segmento, void* buffer, t_list* listaSticks, pthread_mutex_t* mutexListaSticks);

#endif