#include <manejo_memoria.h>

t_list *tablaGeneralSegmentos; // t_segmento + pid
pthread_mutex_t mutexTablaGeneralSegmentos;
t_list *tablaHuecosLibres;
pthread_mutex_t mutexTablaHuecosLibres;

sem_t sePuedeCompactar;
uint32_t tamanio_total_libre=0;

uint32_t max(uint32_t a, uint32_t b) { return a > b ? a : b; }
uint32_t min(uint32_t a, uint32_t b) { return a < b ? a : b; }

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

t_hueco* buscar_hueco(uint32_t tamanio, uint32_t (*cond)(uint32_t, uint32_t)) {
    t_hueco* resultado = NULL;
    for (int i = 0; i < list_size(tablaHuecosLibres); ++i) {
        t_hueco* hueco = list_get(tablaHuecosLibres, i);
        if (hueco->limite >= tamanio) {
            if (resultado == NULL || cond(hueco->limite, resultado->limite) == hueco->limite) {
                resultado = hueco;
            }
        }
    }
    return resultado;
}

void mem_alloc(t_contexto_ejecucion* contexto, uint32_t id_segmento, uint32_t tamanio, t_config* cfg) {
    //buscar en la tabla de huecos libres con best o worst fit, sino compactar
    char* algoritmo = config_get_string_value(cfg, "ALLOCATION_STRATEGY");
    int delay_compactacion = config_get_int_value(cfg, "COMPACTION_DELAY")*1000;

    int algorithm_type;
    if (strcmp(algoritmo, "BEST") == 0)
        algorithm_type = ALGORITMO_BEST_FIT;
    else if (strcmp(algoritmo, "WORST") == 0)
        algorithm_type = ALGORITMO_WORST_FIT;
    else { loggear_error(logger, &mutex_logger, "Tipo inválido de algoritmo"); exit(EXIT_FAILURE); }

    t_hueco* huecoAsignar = NULL;
    uint32_t (*cond)(uint32_t, uint32_t);

    switch(algorithm_type) {
        case ALGORITMO_BEST_FIT:
            cond = min;//el hueco más pequeño en el que quepa
            break;
        case ALGORITMO_WORST_FIT:
            cond = max;//idem pero el más grande
            break;
        default:
            loggear_warning(logger, &mutex_logger, "Algoritmo invalido");
    }

    huecoAsignar = buscar_hueco(tamanio, cond); //de acuerdo al algoritmo, usa una u otra condición

    if(huecoAsignar == NULL && tamanio_total_libre >= tamanio) { //si no encuentra un hueco, hay que COMPACTAAAAAR
        loggear_warning(logger, &mutex_logger, "PID: %d - No se encontró hueco para asignar segmento %d de tamaño %d, intentando compactar", contexto->pid, id_segmento, tamanio);
        compactar_memoria(delay_compactacion);
        huecoAsignar = list_get(tablaHuecosLibres, 0); //después de compactar debería quedar un único hueco con toda la memoria libre
        if(huecoAsignar->limite < tamanio) { //y si sigue sin haber suficiente espacio, estamos en el horno
            loggear_warning(logger, &mutex_logger, "PID: %d - No se pudo crear segmento %d de tamaño %d", contexto->pid, id_segmento, tamanio);
            return(EXIT_FAILURE);
        }
    }

    uint32_t baseAsignar = huecoAsignar->base; //porque cuando se ocupa el hueco, se modifica el valor a la base

    // ocupamos el hueco
    huecoAsignar->base = huecoAsignar->base + tamanio;
    huecoAsignar->limite = huecoAsignar->limite - tamanio;
    if (huecoAsignar->limite == 0) {
        pthread_mutex_lock(&mutexTablaHuecosLibres);
        list_remove_element(tablaHuecosLibres, huecoAsignar);
        pthread_mutex_unlock(&mutexTablaHuecosLibres);
        free(huecoAsignar);
    }
    tamanio_total_libre -= tamanio;
    
    //agregar segmento a tabla general
    t_segmentoMem* nuevoSegmentoGral = malloc(sizeof(t_segmentoMem));
    nuevoSegmentoGral->pid = contexto->pid;
    nuevoSegmentoGral->id = id_segmento;
    nuevoSegmentoGral->base = baseAsignar;
    nuevoSegmentoGral->limite = tamanio;

    pthread_mutex_lock(&mutexTablaGeneralSegmentos);
    list_add(tablaGeneralSegmentos, nuevoSegmentoGral);
    pthread_mutex_unlock(&mutexTablaGeneralSegmentos);

    //agregar segmento a la tabla de segmentos del contexto
    t_segmento* nuevoSegmento = malloc(sizeof(t_segmento));
    nuevoSegmento->id = id_segmento;
    nuevoSegmento->base = baseAsignar;
    nuevoSegmento->limite = tamanio;

    if (contexto) {
        pthread_mutex_lock(&mutexListaContextos);
        list_add(contexto->tabla_segmentos, nuevoSegmento);
        pthread_mutex_unlock(&mutexListaContextos);
    } else {
        loggear_warning(logger, &mutex_logger, "No se encontró contexto para PID %u al asignar segmento %d", contexto->pid, id_segmento);
    }
}

void* compactar_memoria(int delay_compactacion) {
    sem_init(&sePuedeCompactar, 0, 0);
    //notificar a Scheduler que hay que desalojar TODAS las cpus por compactación!!
    int op_notificar = OP_HAY_COMPACTACION;
    send(socket_scheduler_avisos, &op_notificar, sizeof(op_notificar), 0);

    //wait(sePuedeCompactar); y cuando se reciba confirmación en peticiones, poner signal(sePuedeCompactar)
    sem_wait(&sePuedeCompactar);
    loggear_info(logger, &mutex_logger, "Iniciando compactación en Kernel Memory...");

    //acá iría la lógica de compactación..

    sem_destroy(&sePuedeCompactar);
    usleep(delay_compactacion);
    loggear_info(logger, &mutex_logger, "Compactación Finalizada!!");
    return NULL;
}