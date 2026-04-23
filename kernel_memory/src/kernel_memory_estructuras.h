#ifndef KERNEL_MEMORY_ESTRUCTURAS_H_
#define KERNEL_MEMORY_ESTRUCTURAS_H_

#include "utils/estructuras.h"
extern t_list *listaCPUsConectados;
extern pthread_mutex_t mutexCPUsConectados;

extern t_list *listaSticks;
extern pthread_mutex_t mutexListaSticks;

extern t_list *listaContextos;
extern pthread_mutex_t mutexListaContextos;

t_stick* buscar_stick_por_socket(int socket);
t_cpu* buscar_cpu_por_socket(int socket);

void manejar_desconexion_stick(int socket);
void manejar_desconexion_cpu(int socket);

void destruir_cpu(void *elem);
void destruir_stick(void *elem);

t_contexto_ejecucion* crear_contexto_inicializado(uint32_t pid);
void inicializar_registros(t_contexto_ejecucion* unContexto);
void* serializar_contexto(t_contexto_ejecucion* unContexto, int* size);
void enviar_contexto(t_contexto_ejecucion* unContexto, int sock);
void eliminar_contexto(t_contexto_ejecucion* unContexto);

#endif //KERNEL_MEMORY_ESTRUCTURAS_H_