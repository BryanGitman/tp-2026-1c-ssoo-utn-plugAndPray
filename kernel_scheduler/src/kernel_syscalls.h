#ifndef KERNEL_SCHEDULER_SYSCALLS_H_
#define KERNEL_SCHEDULER_SYSCALLS_H_

#include "utils/estructuras.h"
#include <signal.h>
#include <commons/config.h>
#include <commons/log.h>
#include <pthread.h>
#include <utils/protocolo.h>
#include <stdint.h>
#include <commons/collections/queue.h>
#include <kernel_scheduler_desconexion.h>
#include <kernel_planificacion.h>

void notificar_creacion_proceso_a_memory(uint32_t pid, const char* path, int socket_memory);
void crear_proceso(const char* path, uint32_t prioridad, int socket_memory);
void finalizar_proceso_syscall(uint32_t pid, int socket_memory);

void manejar_IO_STDOUT (t_list* campos, uint32_t pid);
void agregar_mutex_a_lista(t_mutex* mutex);
void destruir_mutex(t_mutex* mutex);
t_io* buscar_io_por_tipo(int tipo);
void manejar_IO_SLEEP(t_list* campos, uint32_t pid);
void manejar_IO_STDIN(t_list* campos, uint32_t pid);
void manejar_IO_STDOUT(t_list* campos, uint32_t pid);
void manejar_chau_io(int socket);
void destruir_mutex(t_mutex* mutex);
t_ioSTDIN* buscar_stdin_info_por_pid(int pid);
t_pcb* buscar_pcb_por_pid(uint32_t pid);
void crear_mutex(char* nombre_mutex);
void bloquear_mutex(char* nombre_mutex, uint32_t pid);
void desbloquear_mutex(char* nombre_mutex);
t_mutex* buscar_mutex_por_id(char* nombre_mutex);
#endif //KERNEL_SCHEDULER_SYSCALLS_H_