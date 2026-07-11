#ifndef KERNEL_SCHEDULER_SYSCALLS_H_
#define KERNEL_SCHEDULER_SYSCALLS_H_

#include <stdint.h>
#include <utils/estructuras.h>  
#include <utils/protocolo.h>
#include <commons/log.h>
#include <signal.h>
#include <pthread.h>
#include <commons/collections/queue.h>
#include <kernel_scheduler_desconexion.h>

extern t_list*          procesos_pendientes_memory;
extern pthread_mutex_t  mutex_pendientes_memory;
extern uint32_t pid_mem_alloc_pendiente;
extern pthread_mutex_t mutex_mem_alloc_pendiente;
extern uint32_t pid_mem_free_pendiente;
extern pthread_mutex_t mutex_mem_free_pendiente;


void confirmar_proceso_creado(uint32_t pid);
void notificar_creacion_proceso_a_memory(uint32_t pid, const char* path, int socket_memory);
void crear_proceso(const char* path, uint32_t prioridad, int socket_memory);
void finalizar_proceso_syscall(uint32_t pid, int socket_memory);
void manejar_IO_STDOUT (t_list* campos, uint32_t pid, int socket_memory);
void agregar_mutex_a_lista(t_mutex* mutex);
t_io* buscar_io_por_tipo(int tipo);
void manejar_IO_SLEEP(t_list* campos, uint32_t pid);
void manejar_IO_STDIN(t_list* campos, uint32_t pid, int socket_memory);
void manejar_chau_io(int socket_io, int socket_memory_peticiones);
void destruir_mutex(t_mutex* mutex);
t_ioSTDIN* buscar_stdin_info_por_pid(int pid);
t_pcb* buscar_pcb_por_pid(uint32_t pid);
t_pcb* buscar_pcb_por_pid_sin_loggeo(uint32_t pid); 
void enviar_contexto_a_memory(t_list* campos_contexto, int socket_memory);
void crear_mutex(char* nombre_mutex);
bool bloquear_mutex(char* nombre_mutex, uint32_t pid);
void desbloquear_mutex(char* nombre_mutex);
t_mutex* buscar_mutex_por_id(char* nombre_mutex);
void inicializar_syscalls(); 
void manejar_mem_free(uint32_t pid, uint32_t id_segmento, int socket_memory);
void manejar_mem_alloc(uint32_t pid, uint32_t id_segmento, uint32_t tamanio, int socket_memory);
t_cpu_scheduler* buscar_cpu_por_id(uint32_t id_cpu);

// --- Cola por dispositivo de IO (evita 2 pedidos en vuelo a la misma IO) ---
void inicializar_estado_io(t_io* io);
void liberar_io_y_despachar_siguiente(t_io* io, int socket_memory);

#endif //KERNEL_SCHEDULER_SYSCALLS_H_