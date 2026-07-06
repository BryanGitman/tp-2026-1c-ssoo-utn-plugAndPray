#ifndef KERNEL_MEMORY_ESTRUCTURAS_H_
#define KERNEL_MEMORY_ESTRUCTURAS_H_
#include <pthread.h>
#include <semaphore.h>

#include "utils/estructuras.h"

extern t_log* logger; 
extern pthread_mutex_t mutex_logger;

extern t_config *cfg;

struct proceso_nuevo {
    uint32_t pid;
    char* path_instrucciones;
    t_list* instrucciones;
};
typedef struct proceso_nuevo t_proceso;

extern t_list *listaCPUsConectados;
extern pthread_mutex_t mutexCPUsConectados;

extern t_list *listaSticks;
extern pthread_mutex_t mutexListaSticks;

extern t_list *listaContextos;
extern pthread_mutex_t mutexListaContextos;

extern t_list *listaPathsXPID;
extern pthread_mutex_t mutexListaPathsXPID;

extern int socket_scheduler_peticiones;
extern int socket_scheduler_avisos;

t_stick* buscar_stick_por_socket(int socket);
t_cpu* buscar_cpu_por_socket(int socket);

void manejar_desconexion_stick(int socket);
void manejar_desconexion_cpu(int socket);

void destruir_cpu(void *elem);
void destruir_stick(void *elem);

t_contexto_ejecucion* buscar_contexto_por_pid(uint32_t pid);
char* buscar_path_por_pid(uint32_t pid);
t_proceso* buscar_proceso_por_pid(uint32_t pid);
t_segmento *buscar_segmento_por_id(t_list* tabla_segmentos, uint32_t id_segmento);

t_contexto_ejecucion* crear_contexto_inicializado(uint32_t pid);
void inicializar_registros(t_contexto_ejecucion* unContexto);
void enviar_contexto(t_contexto_ejecucion* unContexto, int sock);
void eliminar_contexto(t_contexto_ejecucion* unContexto);
void actualizar_contexto_por_pid(uint32_t pid, t_list* campos, int sock, int index_contexto);

t_list* cargar_instrucciones(const char* path);
void destruir_proceso(void* elem);
char* buscar_instruccion_por_pid(uint32_t pid, uint32_t pc);

#endif //KERNEL_MEMORY_ESTRUCTURAS_H_