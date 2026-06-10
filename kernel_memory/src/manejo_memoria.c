#include <manejo_memoria.h>

t_list *tablaGeneralSegmentos; // t_segmento + pid
pthread_mutex_t mutexTablaGeneralSegmentos;
t_list *tablaHuecosLibres;
pthread_mutex_t mutexTablaHuecosLibres;

t_segmento* buscar_segmento_por_id(t_list* tabla_segmentos, int id_segmento){
    t_segmento* resultado = NULL;
    for (int i = 0; i < list_size(tabla_segmentos); ++i) {
        t_segmento* seg = list_get(tabla_segmentos, i);
        if (seg->id == id_segmento) {
            resultado = seg;
            break;
        }
    }
    return resultado;
}

t_hueco buscar_hueco(uint32_t tamanio, ){

}

void mem_alloc(uint32_t pid, uint32_t id_segmento, uint32_t tamanio, t_config* cfg) {
    //buscar en la tabla de huecos libres con best o worst fit, si no probar con la suma de los huecos y compactar
    char* algoritmo = config_get_string_value(cfg, "ALLOCATION_STRATEGY");
    //int delay_compactacion = config_get_int_value(cfg, "COMPACTION_DELAY")*1000;

    int algorithm_type;
    if (strcmp(algoritmo, "BEST") == 0)
        algorithm_type = ALGORITMO_BEST_FIT;
    else if (strcmp(algoritmo, "WORST") == 0)
        algorithm_type = ALGORITMO_WORST_FIT;
    else { loggear_error(logger, &mutex_logger, "Tipo inválido de algoritmo"); exit(EXIT_FAILURE); }

    switch(algorithm_type) {
        case ALGORITMO_BEST_FIT:
            buscar_hueco_mas_chico();
            break;
        case ALGORITMO_WORST_FIT:
            buscar_hueco_mas_grande();
            break;
        default:
            loggear_warning(logger, &mutex_logger, "Algoritmo invalido");
    }

    /*//crear segmento, agregar a tabla general y a tabla de segmentos del contexto
    t_segmento* nuevoSegmento = malloc(sizeof(t_segmento));
    nuevoSegmento->id = id_segmento;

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