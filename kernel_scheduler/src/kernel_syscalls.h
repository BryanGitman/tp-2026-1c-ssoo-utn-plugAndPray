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

#endif //KERNEL_SCHEDULER_SYSCALLS_H_