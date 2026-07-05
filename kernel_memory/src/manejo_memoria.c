#include <manejo_memoria.h>

t_list *tablaGeneralSegmentos; // t_segmento + pid
pthread_mutex_t mutexTablaGeneralSegmentos;
t_list *tablaHuecosLibres;
pthread_mutex_t mutexTablaHuecosLibres;

sem_t sePuedeCompactar;
uint32_t tamanio_total_libre=0;
pthread_mutex_t mutexTamanioTotalLibre;

t_list *tablaBloques;
pthread_mutex_t mutexTablaBloques;

uint32_t max(uint32_t a, uint32_t b) { return a > b ? a : b; }
uint32_t min(uint32_t a, uint32_t b) { return a < b ? a : b; }

t_segmentoMem* buscar_segmentoMem_por_id(t_list* tabla_segmentos, uint32_t id_segmento, uint32_t pid){
    t_segmentoMem* resultado = NULL;
    for (int i = 0; i < list_size(tabla_segmentos); ++i) {
        t_segmentoMem* seg = list_get(tabla_segmentos, i);
        if (seg->id == id_segmento && seg->pid == pid) {
            resultado = seg;
            break;
        }
    }
    return resultado;
}

t_hueco* buscar_hueco(t_list* tabla_huecos, uint32_t tamanio, uint32_t (*cond)(uint32_t, uint32_t)) {
    t_hueco* resultado = NULL;
    for (int i = 0; i < list_size(tabla_huecos); ++i) {
        t_hueco* hueco = list_get(tabla_huecos, i);
        if (hueco->limite >= tamanio) {
            if (resultado == NULL || cond(hueco->limite, resultado->limite) == hueco->limite) {
                resultado = hueco;
            }
        }
    }
    return resultado;
}

bool ordenar_segmentos_por_base(void* a, void* b) {
    return ((t_segmentoMem*)a)->base < ((t_segmentoMem*)b)->base;
}

bool ordenar_huecos_por_base(void* a, void* b) {
    return ((t_hueco*)a)->base < ((t_hueco*)b)->base;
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

    pthread_mutex_lock(&mutexTablaHuecosLibres);
    huecoAsignar = buscar_hueco(tablaHuecosLibres, tamanio, cond); //de acuerdo al algoritmo, usa una u otra condición
    pthread_mutex_unlock(&mutexTablaHuecosLibres);

    if(huecoAsignar == NULL && tamanio_total_libre >= tamanio) { //si no encuentra un hueco, hay que COMPACTAAAAAR
        loggear_warning(logger, &mutex_logger, "PID: %d - No se encontró hueco para asignar segmento %d de tamaño %d, intentando compactar", contexto->pid, id_segmento, tamanio);
        compactar_memoria(delay_compactacion);
        pthread_mutex_lock(&mutexTablaHuecosLibres);
        huecoAsignar = list_get(tablaHuecosLibres, 0); //después de compactar debería quedar un único hueco con toda la memoria libre
        pthread_mutex_unlock(&mutexTablaHuecosLibres);
        if(huecoAsignar->limite < tamanio) { //y si sigue sin haber suficiente espacio, estamos en el horno
            loggear_warning(logger, &mutex_logger, "PID: %d - No se pudo crear segmento %d de tamaño %d", contexto->pid, id_segmento, tamanio);
            return; //(?)hay que cortar la ejecución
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
    pthread_mutex_lock(&mutexTamanioTotalLibre);
    tamanio_total_libre -= tamanio;
    pthread_mutex_unlock(&mutexTamanioTotalLibre);
    
    //agregar segmento a tabla general
    t_segmentoMem* nuevoSegmentoGral = malloc(sizeof(t_segmentoMem));
    nuevoSegmentoGral->pid = contexto->pid;
    nuevoSegmentoGral->id = id_segmento;
    nuevoSegmentoGral->base = baseAsignar;
    nuevoSegmentoGral->limite = tamanio;

    pthread_mutex_lock(&mutexTablaGeneralSegmentos);
    list_add(tablaGeneralSegmentos, nuevoSegmentoGral);
    list_sort(tablaGeneralSegmentos, ordenar_segmentos_por_base);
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
    
    //mover todos los segmentos para que estén contiguos y no haya entre ellos huecos
    uint32_t proxima_base=0;//base a la que debería apuntar un segmento para que esté contiguo al anterior
    pthread_mutex_lock(&mutexTablaGeneralSegmentos);
    uint32_t tamanioTablaGeneralSegmentos = list_size(tablaGeneralSegmentos); 
    list_sort(tablaGeneralSegmentos, ordenar_segmentos_por_base);
    for(int i=0; i<tamanioTablaGeneralSegmentos; i++) {
        t_segmentoMem* unSegmento = list_get(tablaGeneralSegmentos, i);
        
        if(unSegmento->base != proxima_base) {
            mover_segmento(unSegmento, proxima_base);
            actualizar_segmento_contexto(unSegmento, proxima_base);
        }
        
        proxima_base += unSegmento->limite;
    }
    pthread_mutex_unlock(&mutexTablaGeneralSegmentos);

    //agregar el único hueco a la tabla de huecos libres, que está al final de la memoria
    t_hueco* unHueco = malloc(sizeof(t_hueco));
    unHueco->base = proxima_base;
    pthread_mutex_lock(&mutexTamanioTotalLibre);
    unHueco->limite = tamanio_total_libre;
    pthread_mutex_unlock(&mutexTamanioTotalLibre);
    pthread_mutex_lock(&mutexTablaHuecosLibres);
    list_clean_and_destroy_elements(tablaHuecosLibres,free);
    list_add(tablaHuecosLibres, unHueco);
    pthread_mutex_unlock(&mutexTablaHuecosLibres);
    
    sem_destroy(&sePuedeCompactar);
    usleep(delay_compactacion);
    int op_notificar = OP_COMPACTACION_FINALIZADA;
    send(socket_scheduler_avisos, &op_notificar, sizeof(op_notificar), 0);
    loggear_info(logger, &mutex_logger, "Compactación Finalizada!!");
    return NULL;
}

void mover_segmento(t_segmentoMem* segmento, uint32_t nueva_base) {
    //traerse el segmento de las sticks
    void* buffer = leer_memoria(segmento);
    //moverlo a la nueva base, OjO puede ser que el segmento termine en varias sticks
    segmento->base = nueva_base; //como es un puntero ya modifica el segmentoo de la tabla general
    escribir_memoria(segmento, buffer);
    free(buffer);
}

void actualizar_segmento_contexto(t_segmentoMem* segmento, uint32_t nueva_base) {
    //actualizar segmento en la tabla de segmentos del contexto correspondiente
    t_contexto_ejecucion* contexto = buscar_contexto_por_pid(segmento->pid);
    if (contexto) {
        pthread_mutex_lock(&mutexListaContextos);
        t_segmento* segmentoContexto = buscar_segmento_por_id(contexto->tabla_segmentos, segmento->id);
        if (segmentoContexto) {
            segmentoContexto->base = nueva_base;
            pthread_mutex_unlock(&mutexListaContextos);
        } 
        else {
            pthread_mutex_unlock(&mutexListaContextos);
            loggear_warning(logger, &mutex_logger, "No se encontró segmento %d en tabla de segmentos del contexto de PID %u al actualizar por compactación", segmento->id, contexto->pid);
        }
    } 
    else {
        loggear_warning(logger, &mutex_logger, "No se encontró contexto para PID %u al actualizar por compactación", segmento->pid);
    }

}

void* leer_memoria(t_segmentoMem* segmento) {
    void* buffer = malloc(segmento->limite); //el contenido
    uint32_t seg_inicio = segmento->base;
    uint32_t seg_fin = segmento->base + segmento->limite;
    uint32_t bytes_leidos = 0;

    uint32_t offset_stick = 0;//para posición de stick en memoria

    //revisar si en cada stick hay que ir a leer o no
    pthread_mutex_lock(&mutexListaSticks);
    for(int i=0; i<list_size(listaSticks);i++){
        t_stick* unaStick = list_get(listaSticks, i);
        uint32_t stick_inicio = offset_stick;
        uint32_t stick_fin = stick_inicio + unaStick->size;

        //verificar si se solapa el segmento con la stick
        if (stick_fin > seg_inicio && stick_inicio < seg_fin){
            uint32_t inicio_overlap = max(seg_inicio, stick_inicio);
            uint32_t fin_overlap = min(seg_fin, stick_fin);

            uint32_t df_posta =inicio_overlap - stick_inicio;
            uint32_t tamanio = fin_overlap - inicio_overlap;

            t_paquete* p = crear_paquete();
            p->codigo_operacion = OP_LEER_STICK;
            agregar_a_paquete(p, &df_posta, sizeof(df_posta));
            agregar_a_paquete(p, &tamanio, sizeof(tamanio));
            enviar_paquete(p, unaStick->socket);
            eliminar_paquete(p);

            int op = recibir_operacion(unaStick->socket);
            t_list* resp = recibir_paquete(unaStick->socket);
            if (op != OP_LEIDO || !resp || list_size(resp) < 2) {
                loggear_error(logger, &mutex_logger,"leer_memoria: respuesta invalida del stick %d", i);
                if (resp) list_destroy_and_destroy_elements(resp, free);
                pthread_mutex_unlock(&mutexListaSticks);
                free(buffer);
                return NULL;
            }

            uint32_t leido = (uint32_t) list_get(resp, 0);
            void* datos = list_get(resp, 1);

            if (leido != tamanio) {
                loggear_error(logger, &mutex_logger,"leer_memoria: stick %d devolvio %u bytes, se esperaban %u",i, leido, tamanio);
                if (resp) list_destroy_and_destroy_elements(resp, free);
                pthread_mutex_unlock(&mutexListaSticks);
                free(buffer);
                return NULL;
            }

            memcpy((uint8_t*)buffer + bytes_leidos, datos, leido);
            bytes_leidos += leido;


            list_destroy_and_destroy_elements(resp, free);
        }

        offset_stick += unaStick->size;
        if(offset_stick >= seg_fin) break; //si ya se leyo todo el segmento, hay que salir del bucle
    }
    pthread_mutex_unlock(&mutexListaSticks);
    return buffer;
}

void escribir_memoria(t_segmentoMem* segmento, void* buffer) {
    uint32_t seg_inicio = segmento->base;
    uint32_t seg_fin = segmento->base + segmento->limite;
    uint32_t bytes_escritos = 0;

    uint32_t offset_stick = 0;//para posición de stick en memoria

    //revisar si en cada stick hay que ir a escribir o no
    pthread_mutex_lock(&mutexListaSticks);
    for(int i=0; i<list_size(listaSticks);i++){
        t_stick* unaStick = list_get(listaSticks, i);
        uint32_t stick_inicio = offset_stick;
        uint32_t stick_fin = stick_inicio + unaStick->size;

        //verificar si se solapa el segmento con la stick
        if (stick_fin > seg_inicio && stick_inicio < seg_fin){
            uint32_t inicio_overlap = max(seg_inicio, stick_inicio);
            uint32_t fin_overlap = min(seg_fin, stick_fin);

            uint32_t df_posta =inicio_overlap - stick_inicio;
            uint32_t tamanio = fin_overlap - inicio_overlap;
            void* chunk = (uint8_t*)buffer + bytes_escritos;

            t_paquete* paq = crear_paquete();
            paq->codigo_operacion = OP_ESCRIBIR_STICK;
            agregar_a_paquete(paq, &df_posta, sizeof(df_posta));
            agregar_a_paquete(paq, &tamanio,sizeof(tamanio));
            agregar_a_paquete(paq, chunk,tamanio);
            enviar_paquete(paq, unaStick->socket);
            eliminar_paquete(paq);

            int op = recibir_operacion(unaStick->socket);
            t_list* resp = recibir_paquete(unaStick->socket);
            if (op != OP_ESCRITO || !resp || list_size(resp) < 1) {
                loggear_error(logger, &mutex_logger, "escribir_memoria: respuesta invalida del stick %d", i);
                if (resp) list_destroy_and_destroy_elements(resp, free);
                pthread_mutex_unlock(&mutexListaSticks);
                return;
            }


            uint8_t ok = *(uint8_t*) list_get(resp, 0);
            list_destroy_and_destroy_elements(resp, free);


            if (ok == 0) {
                loggear_error(logger, &mutex_logger,"escribir_memoria: stick %d reporto error al escribir dir_local=%u tam=%u",i, df_posta, tamanio);
                pthread_mutex_unlock(&mutexListaSticks);
                return;
            }


            bytes_escritos += tamanio;
        }

        offset_stick += unaStick->size;
        if(offset_stick >= seg_fin) break; //si ya se leyo todo el segmento, hay que salir del bucle
    }
    pthread_mutex_unlock(&mutexListaSticks);
    return buffer;
}

void mem_free(t_contexto_ejecucion* contexto, uint32_t id_segmento) {
    //buscar segmento en tabla general para obtener base y limite, sino no se puede liberar
    t_segmentoMem* segmentoGral = buscar_segmentoMem_por_id(tablaGeneralSegmentos, id_segmento, contexto->pid);

    if (segmentoGral == NULL) {
        loggear_warning(logger, &mutex_logger, "No se encontró segmento %d para PID %u en tabla general al liberar", id_segmento, contexto->pid);
        int op_notificar = OP_MEM_FREE_FAIL;
        send(socket_scheduler_avisos, &op_notificar, sizeof(op_notificar), 0);
        return;
    }

    //liberar el espacio que ocupaba el segmento, es decir agregar un nuevo hueco a la tabla de huecos libres
    t_hueco* nuevoHueco = malloc(sizeof(t_hueco));
    nuevoHueco->base = segmentoGral->base;
    nuevoHueco->limite = segmentoGral->limite;

    pthread_mutex_lock(&mutexTablaHuecosLibres);
    list_add(tablaHuecosLibres, nuevoHueco);
    list_sort(tablaHuecosLibres, ordenar_huecos_por_base);
    pthread_mutex_unlock(&mutexTablaHuecosLibres);

    pthread_mutex_lock(&mutexTamanioTotalLibre);
    tamanio_total_libre += segmentoGral->limite;
    pthread_mutex_unlock(&mutexTamanioTotalLibre);

    //eliminar el segmento de la tabla general
    pthread_mutex_lock(&mutexTablaGeneralSegmentos);
    list_remove_element(tablaGeneralSegmentos, segmentoGral);
    pthread_mutex_unlock(&mutexTablaGeneralSegmentos);
    free(segmentoGral);

    //eliminar el segmento de la tabla de segmentos del contexto
    t_segmento* segmentoContexto = buscar_segmento_por_id(contexto->tabla_segmentos, id_segmento);
    if (segmentoContexto) {
        pthread_mutex_lock(&mutexListaContextos);
        list_remove_element(contexto->tabla_segmentos, segmentoContexto);
        pthread_mutex_unlock(&mutexListaContextos);
        free(segmentoContexto);
        int op_notificar = OP_MEM_FREE_OK;
        send(socket_scheduler_avisos, &op_notificar, sizeof(op_notificar), 0);
        loggear_info(logger, &mutex_logger, "PID: %d - Segmento Liberado %d", pid, id_segmento);
    } else {
        loggear_warning(logger, &mutex_logger, "No se encontró segmento %d en tabla de segmentos del contexto de PID %u al liberar", id_segmento, contexto->pid);
        int op_notificar = OP_MEM_FREE_FAIL;
        send(socket_scheduler_avisos, &op_notificar, sizeof(op_notificar), 0);
    }
}

//TO DO:
void suspender_proceso(uint32_t pid){
    //pasar los seg del stick (leer) a swap(escribir), OjO que tam seg>tam bloque
    //después de confirmación:
    //- marcar ocupado en el bitarray de swap (agregar pq posición corresponde al numero de bloque, 0 libre y 1 ocupado)
    //- agregar hueco a la tabla de sticks libres
    //agregar en segmentoMem u bool de si está en swap o no?
}

void desuspender_proceso(uint32_t pid){
    //hacer pseudo_alloc: tener pseudo de las estructuras y acomodar en las tablas, sin compactar ni mandar a stick!!
    //si tira compactación: avisar a scheduler que no se puede.
    //si no tira compactación:
    //- pedir de a uno los bloques(leer) hasta tener todo un segmento y escribirlo en stick (escribir)
    //- actualizar tablas (tabla huecos libres y bitarray de swap, tabla general de seg, tabla de seg del contexto, tabla de swap)
    //- notificar a scheduler que el proceso ya está entero en las sticks
}

//revisar de acuerdo a lo que dijeron en soporte:
bool pseudo_alloc(t_segmentoMem* segmento, t_list* tabla_segmentos, t_list* tabla_huecos, uint32_t tamanio_libre, t_config* cfg) {
    //buscar en la tabla de huecos libres con best o worst fit, sino compactar
    char* algoritmo = config_get_string_value(cfg, "ALLOCATION_STRATEGY");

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

    huecoAsignar = buscar_hueco(tabla_huecos, segmento->limite, cond); //de acuerdo al algoritmo, usa una u otra condición

    if(huecoAsignar == NULL) { //si no encuentra un hueco, hay que abortar
        loggear_warning(logger, &mutex_logger, "No se encontró hueco para asignar segmento %d del proceso a desuspender", segmento->id);
        return false;
    }

    uint32_t baseAsignar = huecoAsignar->base; //porque cuando se ocupa el hueco, se modifica el valor a la base

    // ocupamos el hueco
    huecoAsignar->base = huecoAsignar->base + segmento->limite;
    huecoAsignar->limite = huecoAsignar->limite - segmento->limite;
    if (huecoAsignar->limite == 0) {
        list_remove_element(tabla_huecos, huecoAsignar);
        free(huecoAsignar);
    }
    tamanio_libre -= segmento->limite;
    
    //agregar segmento a tabla general
    t_segmentoMem* nuevoSegmentoGral = malloc(sizeof(t_segmentoMem));
    nuevoSegmentoGral->pid = contexto->pid;
    nuevoSegmentoGral->id = segmento->id;
    nuevoSegmentoGral->base = baseAsignar;
    nuevoSegmentoGral->limite = segmento->limite;

    list_add(tabla_segmentos, nuevoSegmentoGral);
    list_sort(tabla_segmentos, ordenar_segmentos_por_base);

    //cambiar base en el segmento
    segmento->base = baseAsignar;

    return true;
}

void evaluar_desuspension(t_contexto_ejecucion* contexto) {
    pthread_mutex_lock(&mutexTablaGeneralSegmentos);
    t_list* tablaGeneralSegmentosCopia = list_duplicate(tablaGeneralSegmentos);
    pthread_mutex_unlock(&mutexTablaGeneralSegmentos);

    pthread_mutex_lock(&mutexTablaHuecosLibres);
    t_list* tablaHuecosLibresCopia = list_duplicate(tablaHuecosLibres);
    pthread_mutex_unlock(&mutexTablaHuecosLibres);


    
     // Verificar si el proceso tiene segmentos en memoria
    // Verificar si el proceso puede ser desuspendido (ejemplo: no genera compactación)
    // Implementar la lógica según los criterios definidos para la desuspensión
}