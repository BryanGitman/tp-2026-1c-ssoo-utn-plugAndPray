#ifndef MANEJO_MEMORIA_H_
#define MANEJO_MEMORIA_H_
#include <pthread.h>
#include <semaphore.h>

#include "utils/estructuras.h"

extern t_list *tablaGeneralSegmentos;
extern pthread_mutex_t mutexTablaGeneralSegmentos;

#endif