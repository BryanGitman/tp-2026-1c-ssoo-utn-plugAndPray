#include <manejo_memoria.h>

t_list *tablaGeneralSegmentos; // t_segmento + pid
pthread_mutex_t mutexTablaGeneralSegmentos;
t_list *tablaHuecosLibres;
pthread_mutex_t mutexTablaHuecosLibres;

void mem_alloc(uint32_t pid, uint32_t id_segmento, uint32_t tamanio){
    //verificar si el id_segmento ya existe, si lo fuera devolver error (no se pueden crear dos segmentos con el mismo id para un mismo proceso)

    //buscar en los huecos libres


    /*//crear segmento, agregar a tabla general y a tabla de segmentos del contexto
    t_segmento* nuevoSegmento = malloc(sizeof(t_segmento));
    nuevoSegmento->id = id_segmento;
    nuevoSegmento->tamanio = tamanio;
    nuevoSegmento->pid = pid;

    pthread_mutex_lock(&mutexTablaGeneralSegmentos);
    list_add(tablaGeneralSegmentos, nuevoSegmento);
    pthread_mutex_unlock(&mutexTablaGeneralSegmentos);

    t_contexto_ejecucion* contexto = buscar_contexto_por_pid(pid);
    if (contexto) {
        list_add(contexto->tabla_segmentos, nuevoSegmento);
    } else {
        loggear_warning(logger, &mutex_logger, "No se encontró contexto para PID %u al asignar segmento %d", pid, id_segmento);
    }*/
}