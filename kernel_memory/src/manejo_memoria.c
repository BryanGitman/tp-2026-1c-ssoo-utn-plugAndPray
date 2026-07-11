#include <manejo_memoria.h>

t_list *tablaGeneralSegmentos; // t_segmento + pid
pthread_mutex_t mutexTablaGeneralSegmentos;
t_list *tablaHuecosLibres;
pthread_mutex_t mutexTablaHuecosLibres;

sem_t sePuedeCompactar;
uint32_t tamanio_total_libre=0;
pthread_mutex_t mutexTamanioTotalLibre;

t_list *tablaProcesosSwap; // t_procesoSwap
pthread_mutex_t mutexTablaProcesosSwap;

t_list *binarioSwap; //bool
pthread_mutex_t mutexBinarioSwap;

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

t_procesoSwap* buscar_procesoSwap_por_pid(uint32_t pid) {
    t_procesoSwap* unProcesoSwap = NULL; //almacena el resultado de la busqueda
    pthread_mutex_lock(&mutexTablaProcesosSwap); //bloqueo para que no se agreguen procesos mientras buscamos
    for (int i = 0; i < list_size(tablaProcesosSwap); ++i) { //recorro todos los procesos en swap
        t_procesoSwap* p = list_get(tablaProcesosSwap, i);
        if (p->pid == pid) { unProcesoSwap = p; break; } //si el proceso tiene el pid que busco sigo
    }
    pthread_mutex_unlock(&mutexTablaProcesosSwap);
    return unProcesoSwap;

}

bool ordenar_segmentos_por_base(void* a, void* b) {
    return ((t_segmentoMem*)a)->base < ((t_segmentoMem*)b)->base;
}

bool ordenar_huecos_por_base(void* a, void* b) {
    return ((t_hueco*)a)->base < ((t_hueco*)b)->base;
}

bool mem_alloc(t_contexto_ejecucion* contexto, uint32_t id_segmento, uint32_t tamanio) {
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

    if (huecoAsignar == NULL) {
        pthread_mutex_lock(&mutexTamanioTotalLibre);
        uint32_t libre_actual = tamanio_total_libre;
        pthread_mutex_unlock(&mutexTamanioTotalLibre);

        if (libre_actual >= tamanio) {
            // Hay espacio total suficiente pero fragmentado: compactar y reintentar
            loggear_warning(logger, &mutex_logger,
                "PID: %d - No se encontró hueco para asignar segmento %d de tamaño %d, intentando compactar",
                contexto->pid, id_segmento, tamanio);
            compactar_memoria(delay_compactacion);
            pthread_mutex_lock(&mutexTablaHuecosLibres);
            huecoAsignar = list_is_empty(tablaHuecosLibres) ? NULL : list_get(tablaHuecosLibres, 0);
            pthread_mutex_unlock(&mutexTablaHuecosLibres);
        }

        // Si sigue sin haber hueco (ni compactando alcanzó, o directamente no había memoria
        // total suficiente): FALLA, sin tocar huecoAsignar->algo.
        if (huecoAsignar == NULL || huecoAsignar->limite < tamanio) {
            loggear_warning(logger, &mutex_logger,
                "PID: %d - No se pudo crear segmento %d de tamaño %d (memoria insuficiente)",
                contexto->pid, id_segmento, tamanio);
            return false;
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

    pthread_mutex_lock(&mutexListaContextos);
    list_add(contexto->tabla_segmentos, nuevoSegmento);
    pthread_mutex_unlock(&mutexListaContextos);

    return true;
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
    op_notificar = OP_COMPACTACION_FINALIZADA;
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

            // No leemos el socket acá: el único hilo que hace recv() sobre
            // el socket km-ms es atender_cliente_stick. Esperamos a que nos
            // avise (por semáforo) que ya llegó la respuesta a este pedido.
            sem_wait(&unaStick->sem_respuesta);

            pthread_mutex_lock(&unaStick->mutex_respuesta);
            bool cayo = unaStick->desconectado;
            int op = unaStick->op_respuesta;
            t_list* resp = unaStick->datos_respuesta;
            unaStick->datos_respuesta = NULL;
            pthread_mutex_unlock(&unaStick->mutex_respuesta);

            if (cayo) {
                loggear_error(logger, &mutex_logger, "leer_memoria: se desconectó el stick %d mientras se esperaba respuesta", i);
                if (resp) list_destroy_and_destroy_elements(resp, free);
                pthread_mutex_unlock(&mutexListaSticks);
                free(buffer);
                return NULL;
            }

            if (op != OP_LEIDO || !resp || list_size(resp) < 2) {
                loggear_error(logger, &mutex_logger,"leer_memoria: respuesta invalida del stick %d", i);
                if (resp) list_destroy_and_destroy_elements(resp, free);
                pthread_mutex_unlock(&mutexListaSticks);
                free(buffer);
                return NULL;
            }

            uint32_t leido = *(uint32_t*) list_get(resp, 0);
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
    if (bytes_leidos != segmento->limite) {
        loggear_error(logger, &mutex_logger,
            "leer_memoria: solo se leyeron %u de %u bytes solicitados (posible falta de cobertura de sticks)",
            bytes_leidos, segmento->limite);
        free(buffer);
        return NULL;
    }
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

            // Idem leer_memoria: esperamos por semáforo, no leemos el socket
            // directamente (eso lo hace únicamente atender_cliente_stick).
            sem_wait(&unaStick->sem_respuesta);

            pthread_mutex_lock(&unaStick->mutex_respuesta);
            bool cayo = unaStick->desconectado;
            int op = unaStick->op_respuesta;
            t_list* resp = unaStick->datos_respuesta;
            unaStick->datos_respuesta = NULL;
            pthread_mutex_unlock(&unaStick->mutex_respuesta);

            if (cayo) {
                loggear_error(logger, &mutex_logger, "escribir_memoria: se desconectó el stick %d mientras se esperaba respuesta", i);
                if (resp) list_destroy_and_destroy_elements(resp, free);
                pthread_mutex_unlock(&mutexListaSticks);
                return;
            }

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
        t_paquete* resp = crear_paquete();
        resp->codigo_operacion = OP_MEM_FREE_FAIL;
        agregar_a_paquete(resp, &(contexto->pid), sizeof(uint32_t));
        enviar_paquete(resp, socket_scheduler_avisos);
        eliminar_paquete(resp);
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

        t_paquete* resp = crear_paquete();
        resp->codigo_operacion = OP_MEM_FREE_OK;
        agregar_a_paquete(resp, &(contexto->pid), sizeof(uint32_t));
        enviar_paquete(resp, socket_scheduler_avisos);
        eliminar_paquete(resp);

        loggear_info(logger, &mutex_logger, "PID: %d - Segmento Liberado %d", contexto->pid, id_segmento);
    } else {
        loggear_warning(logger, &mutex_logger, "No se encontró segmento %d en tabla de segmentos del contexto de PID %u al liberar", id_segmento, contexto->pid);
        t_paquete* resp = crear_paquete();
        resp->codigo_operacion = OP_MEM_FREE_FAIL;
        agregar_a_paquete(resp, &(contexto->pid), sizeof(uint32_t));
        enviar_paquete(resp, socket_scheduler_avisos);
        eliminar_paquete(resp);
    }
}

void suspender_proceso(uint32_t pid, int socket_swap){
    t_contexto_ejecucion* contexto = buscar_contexto_por_pid(pid);
    if(contexto==NULL){
        loggear_error(logger, &mutex_logger, "suspender_proceso: no se encontró contexto para PID %d", pid);
        return;
    }

    t_procesoSwap* procesoSwap = malloc(sizeof(t_procesoSwap));
    procesoSwap->pid = pid;
    procesoSwap->segmentos = list_create();
    //pasar los seg del contexto (leer) a swap(escribir)
loggear_info(logger, &mutex_logger,"1");
    int cantidadSegmentos = list_size(contexto->tabla_segmentos);

    if(cantidadSegmentos == 0){ //si se quiere suspender un proceso sin segmentos
        loggear_info(logger, &mutex_logger, "Intentando suspender proceso PID %d, sin segemntos", pid);
        t_segmentoSwap* unSegmento = malloc(sizeof(t_segmentoSwap));
        unSegmento->id = 0;
        unSegmento->limite = 0;
        unSegmento->bloques = list_create();
        int32_t unNumero = -1;
        list_add(unSegmento->bloques,unNumero);

        t_paquete* paquete = crear_paquete();
        paquete->codigo_operacion = OP_ESCRIBIR_SWAP;
        agregar_a_paquete(paquete, &unNumero, sizeof(unNumero));
loggear_info(logger, &mutex_logger,"Antes de enviar");
        enviar_paquete(paquete, socket_swap);
loggear_info(logger, &mutex_logger,"despues de enviar");
        eliminar_paquete(paquete);
            
loggear_info(logger, &mutex_logger,"esperar");
        int op = recibir_operacion(socket_swap);
        if (op != OP_ESCRITO_SWAP) {
            pthread_mutex_unlock(&mutexBinarioSwap);
            loggear_error(logger, &mutex_logger, "suspender_proceso: respuesta invalida de swap al escribir el proceso %d", pid);
            destruir_segmentoSwap(unSegmento);
            free(procesoSwap);
            return;
            }
        list_add(procesoSwap->segmentos, unSegmento);
    }

    for (int i = 0; i < cantidadSegmentos; i++)
    {
loggear_info(logger, &mutex_logger,"2");
        t_segmento* segmento = list_get(contexto->tabla_segmentos, i);

        t_segmentoSwap* segmentoSwap = malloc(sizeof(t_segmentoSwap));
        segmentoSwap->id = segmento->id;
        segmentoSwap->limite = segmento->limite;
        segmentoSwap->bloques = list_create();
        int cant_bloques = (segmento->limite + size_block_swap - 1) / size_block_swap;
loggear_info(logger, &mutex_logger,"3");
        //por cada bloque en el que tenemos que dividir al segmento en swap, hacemos lectura y escritura
        for (int k = 0; k < cant_bloques; k++)
        {
loggear_info(logger, &mutex_logger,"4");
            // leer parte del segmento
            t_segmentoMem* pseudoSegmento = malloc(sizeof(t_segmentoMem));
            pseudoSegmento->pid = pid;
            pseudoSegmento->id = segmento->id;
            pseudoSegmento->base = segmento->base + (k * size_block_swap);
            pseudoSegmento->limite = (k == cant_bloques - 1) ? (segmento->limite - (k * size_block_swap)) : size_block_swap;
            void* contenidoBloque = leer_memoria(pseudoSegmento);
            if(contenidoBloque==NULL){
                loggear_error(logger, &mutex_logger, "suspender_proceso: fallo al leer segmento %d del proceso %d", segmento->id, pid);
                free(pseudoSegmento);
                destruir_segmentoSwap(segmentoSwap);
                list_destroy_and_destroy_elements(procesoSwap->segmentos, destruir_segmentoSwap);
                free(procesoSwap);
                return;
            }
loggear_info(logger, &mutex_logger,"5");
            uint32_t j; // posicion del bloque en swap
            pthread_mutex_lock(&mutexBinarioSwap);
            for (j = 0; j < size_swap/size_block_swap; j++)
            {
loggear_info(logger, &mutex_logger,"6");
                if(list_get(binarioSwap, j) == true) continue;
                break;
            }
loggear_info(logger, &mutex_logger,"7");
            // escribir en swap en el bloque j
            t_paquete* paquete = crear_paquete();
            paquete->codigo_operacion = OP_ESCRIBIR_SWAP;
            agregar_a_paquete(paquete, &j, sizeof(j));
            agregar_a_paquete(paquete, contenidoBloque, pseudoSegmento->limite);
loggear_info(logger, &mutex_logger,"Antes de enviar");
            enviar_paquete(paquete, socket_swap);
loggear_info(logger, &mutex_logger,"despues de enviar");
            eliminar_paquete(paquete);
            
loggear_info(logger, &mutex_logger,"esperar");
            int op = recibir_operacion(socket_swap);
            if (op != OP_ESCRITO_SWAP) {
                pthread_mutex_unlock(&mutexBinarioSwap);
                loggear_error(logger, &mutex_logger, "suspender_proceso: respuesta invalida de swap al escribir en el bloque %d el segmento %d del proceso %d", j, segmento->id, pid);
                free(contenidoBloque);
                free(pseudoSegmento);
                destruir_segmentoSwap(segmentoSwap);
                list_destroy_and_destroy_elements(procesoSwap->segmentos, destruir_segmentoSwap);
                free(procesoSwap);
                return;
            }
loggear_info(logger, &mutex_logger,"recibido");
            //agrego a la lista de bloques de swap del segmento
            list_add(segmentoSwap->bloques, j);

            //marcar ocupado en el bitarray de swap (agregar pq posición corresponde al numero de bloque, 0 libre y 1 ocupado)
            list_replace(binarioSwap, j, true);
            pthread_mutex_unlock(&mutexBinarioSwap);

            free(contenidoBloque);
            free(pseudoSegmento);
        }
loggear_info(logger, &mutex_logger,"8");
        list_add(procesoSwap->segmentos, segmentoSwap); //agrego el segmento a los swapeados del proceso
loggear_info(logger, &mutex_logger,"9");
        //eliminar el segmento de la tabla general de segmentos
        t_segmentoMem* segmentoGral = buscar_segmentoMem_por_id(tablaGeneralSegmentos, segmento->id, pid);
        pthread_mutex_lock(&mutexTablaGeneralSegmentos);
        list_remove_element(tablaGeneralSegmentos, segmentoGral);
        pthread_mutex_unlock(&mutexTablaGeneralSegmentos);
        free(segmentoGral);
loggear_info(logger, &mutex_logger,"10");
        //marcar hueco libre en la tabla de huecos libres
        t_hueco* segmentont = malloc(sizeof(t_hueco));
        segmentont->base = segmento->base;
        segmentont->limite = segmento->limite;
        pthread_mutex_lock(&mutexTamanioTotalLibre);
        tamanio_total_libre += segmentont->limite;
        pthread_mutex_unlock(&mutexTamanioTotalLibre);
        pthread_mutex_lock(&mutexTablaHuecosLibres);
        list_add(tablaHuecosLibres, segmentont);
        pthread_mutex_unlock(&mutexTablaHuecosLibres);
loggear_info(logger, &mutex_logger,"11");
    }
loggear_info(logger, &mutex_logger,"12");
    //agregar el proceso a la tabla de procesos swapeados
    pthread_mutex_lock(&mutexTablaProcesosSwap);
    list_add(tablaProcesosSwap, procesoSwap);
    pthread_mutex_unlock(&mutexTablaProcesosSwap);
loggear_info(logger, &mutex_logger,"13");
}

void desuspender_proceso(uint32_t pid, int socket_swap){
    t_procesoSwap* procesoSwap = buscar_procesoSwap_por_pid(pid);

    if (procesoSwap == NULL) {
        loggear_error(logger, &mutex_logger, "desuspender_proceso: no se encontró proceso en SWAP para PID %d", pid);
        return;
    }

    //cuando el proceso que fue suspendido no tenía segmentos
    if (list_size(procesoSwap->segmentos) == 1) {
        t_segmentoSwap* unico = list_get(procesoSwap->segmentos, 0);
        int32_t marcador = (int32_t)(intptr_t) list_get(unico->bloques, 0);

        if (unico->limite == 0 && marcador < 0) {
            //pedimos a swap (número de bloque negativo)
            t_paquete* p = crear_paquete();
            p->codigo_operacion = OP_LEER_SWAP;
            agregar_a_paquete(p, &marcador, sizeof(marcador));
            enviar_paquete(p, socket_swap);
            eliminar_paquete(p);

           int op = recibir_operacion(socket_swap);

            if (op != OP_LEIDO_SWAP) {
                loggear_error(logger, &mutex_logger,"desuspender_proceso: respuesta inválida de swap (PID %d sin segmentos)", pid);
                return;
            }
        } 
        pthread_mutex_lock(&mutexTablaProcesosSwap);
        list_destroy_and_destroy_elements(procesoSwap->segmentos, destruir_segmentoSwap);
        list_remove_element(tablaProcesosSwap, procesoSwap);
        free(procesoSwap);
        pthread_mutex_unlock(&mutexTablaProcesosSwap);

        int hay_espacio=1;
        t_paquete* paquete_notificar = crear_paquete();
        paquete_notificar->codigo_operacion = OP_RESPUESTA_ESPACIO_SUSPENDIDO;
        agregar_a_paquete(paquete_notificar, &pid, sizeof(pid));
        agregar_a_paquete(paquete_notificar, &hay_espacio, sizeof(int));
        enviar_paquete(paquete_notificar, socket_scheduler_avisos);
        eliminar_paquete(paquete_notificar);
        return;
    } 
    //creamos estructuras pseudo para poder evaluar el espacio acomodando los segmentos
    pthread_mutex_lock(&mutexTablaGeneralSegmentos);
    t_list* tablaGeneralSegmentosCopia = list_duplicate(tablaGeneralSegmentos);
    pthread_mutex_unlock(&mutexTablaGeneralSegmentos);

    pthread_mutex_lock(&mutexTablaHuecosLibres);
    t_list* tablaHuecosLibresCopia = list_duplicate(tablaHuecosLibres);
    pthread_mutex_unlock(&mutexTablaHuecosLibres);

    pthread_mutex_lock(&mutexTamanioTotalLibre);
    uint32_t tamanio_total_libre_copia = tamanio_total_libre;
    pthread_mutex_unlock(&mutexTamanioTotalLibre);

    t_list* tablaSegmentosContextoCopia = list_create();

    for (int i = 0; i < list_size(procesoSwap->segmentos); i++)
    {
        t_segmentoSwap* segmentoSwapOriginal = list_get(procesoSwap->segmentos, i);
        t_segmentoMem *segmento = malloc(sizeof(t_segmento));
        segmento->pid = procesoSwap->pid;
        segmento->id = segmentoSwapOriginal->id;
        segmento->limite = segmentoSwapOriginal->limite;
        if(!pseudo_alloc(segmento, tablaGeneralSegmentosCopia, tablaHuecosLibresCopia, tamanio_total_libre_copia))
        {
            loggear_error(logger, &mutex_logger, "No se puede desuspender el proceso %d porque tira compactación", procesoSwap->pid);
            int hay_espacio= 0;
            t_paquete* paquete_notificar = crear_paquete();
            paquete_notificar->codigo_operacion = OP_RESPUESTA_ESPACIO_SUSPENDIDO;
            agregar_a_paquete(paquete_notificar, &pid, sizeof(pid));
            agregar_a_paquete(paquete_notificar, &hay_espacio, sizeof(int));
            enviar_paquete(paquete_notificar, socket_scheduler_avisos);
            eliminar_paquete(paquete_notificar);
            return;
        }
        t_segmento *segmentoActualizado = malloc(sizeof(t_segmento));
        segmentoActualizado->id = segmento->id;
        segmentoActualizado->base = segmento->base;
        segmentoActualizado->limite = segmento->limite;
        free(segmento);
        list_add(tablaSegmentosContextoCopia, segmentoActualizado);
    }

    for (int i = 0; i < list_size(procesoSwap->segmentos); i++)
    {
        t_segmentoSwap* segmentoSwapOriginal = list_get(procesoSwap->segmentos, i);
        t_segmento *segmentoActualizado = buscar_segmento_por_id(tablaSegmentosContextoCopia, segmentoSwapOriginal->id);

        t_segmentoMem *segmentoAEscribir = malloc(sizeof(t_segmentoMem));
        segmentoAEscribir->pid = procesoSwap->pid;
        segmentoAEscribir->id = segmentoSwapOriginal->id;

        //leer de swap y escribir en memoria
        for (int j = 0; j < list_size(segmentoSwapOriginal->bloques); j++)
        {
            segmentoAEscribir->base = segmentoActualizado->base + (j * size_block_swap);
            segmentoAEscribir->limite = (j == list_size(segmentoSwapOriginal->bloques) - 1) ? (segmentoActualizado->limite - (j * size_block_swap)) : size_block_swap;
            uint32_t bloque_swap = list_get(segmentoSwapOriginal->bloques, j);
            //leer bloque de swap
            t_paquete* paquete_leer_swap = crear_paquete();
            paquete_leer_swap->codigo_operacion = OP_LEER_SWAP;
            agregar_a_paquete(paquete_leer_swap, &bloque_swap, sizeof(bloque_swap));
            enviar_paquete(paquete_leer_swap, socket_swap);
            eliminar_paquete(paquete_leer_swap);

            int op = recibir_operacion(socket_swap);
            t_list* resp = recibir_paquete(socket_swap);
            if (op != OP_LEIDO_SWAP || !resp || list_size(resp) < 1) {
                loggear_error(logger, &mutex_logger, "desuspender_proceso: respuesta invalida de swap al leer en el bloque %d el segmento %d del proceso %d", bloque_swap, segmentoAEscribir->id, pid);
                if (resp) list_destroy_and_destroy_elements(resp, free);
                return;
            }

            void* datos = list_get(resp, 0);

            //marcar como libre el bloque
            pthread_mutex_lock(&mutexBinarioSwap);
            list_replace(binarioSwap, bloque_swap, false);
            pthread_mutex_unlock(&mutexBinarioSwap);

            //escribir en memoria el bloque (o la parte con contenido) leído
            escribir_memoria(segmentoAEscribir, datos);
        }
        free(segmentoAEscribir);
    }
    //actualizar tabla de segmentos del contexto con la nueva tabla de segmentos del contexto (same con todo)
    t_contexto_ejecucion* contexto = buscar_contexto_por_pid(pid);
    pthread_mutex_lock(&mutexListaContextos);
    list_destroy_and_destroy_elements(contexto->tabla_segmentos, free);
    contexto->tabla_segmentos = tablaSegmentosContextoCopia;
    pthread_mutex_unlock(&mutexListaContextos);

    pthread_mutex_lock(&mutexTablaGeneralSegmentos);
    list_destroy_and_destroy_elements(tablaGeneralSegmentos, free);
    tablaGeneralSegmentos = tablaSegmentosContextoCopia;
    pthread_mutex_unlock(&mutexTablaGeneralSegmentos);

    pthread_mutex_lock(&mutexTablaHuecosLibres);
    list_destroy_and_destroy_elements(tablaHuecosLibres, free);
    tablaHuecosLibres = tablaHuecosLibresCopia;
    pthread_mutex_unlock(&mutexTablaHuecosLibres);

    pthread_mutex_lock(&mutexTamanioTotalLibre);
    tamanio_total_libre = tamanio_total_libre_copia;
    pthread_mutex_unlock(&mutexTamanioTotalLibre);

    //eliminamos proceso de los swappeados
    pthread_mutex_lock(&mutexTablaProcesosSwap);
    list_destroy_and_destroy_elements(procesoSwap->segmentos, destruir_segmentoSwap);
    list_remove_element(tablaProcesosSwap, procesoSwap);
    free(procesoSwap);
    pthread_mutex_unlock(&mutexTablaProcesosSwap);

    int hay_espacio=1;
    t_paquete* paquete_notificar = crear_paquete();
    paquete_notificar->codigo_operacion = OP_RESPUESTA_ESPACIO_SUSPENDIDO;
    agregar_a_paquete(paquete_notificar, &pid, sizeof(pid));
    agregar_a_paquete(paquete_notificar, &hay_espacio, sizeof(int));
    enviar_paquete(paquete_notificar, socket_scheduler_avisos);
    eliminar_paquete(paquete_notificar);

    //si no tira compactación:
    //- pedir de a uno los bloques(leer) hasta tener todo un segmento y escribirlo en stick (escribir)
    //- actualizar tablas (tabla huecos libres y bitarray de swap, tabla general de seg, tabla de seg del contexto, tabla de swap)
    //- notificar a scheduler que el proceso ya está entero en las sticks
}

//revisar de acuerdo a lo que dijeron en soporte:
bool pseudo_alloc(t_segmentoMem* segmento, t_list* tabla_segmentos, t_list* tabla_huecos, uint32_t tamanio_libre) {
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
    nuevoSegmentoGral->pid = segmento->pid;
    nuevoSegmentoGral->id = segmento->id;
    nuevoSegmentoGral->base = baseAsignar;
    nuevoSegmentoGral->limite = segmento->limite;

    list_add(tabla_segmentos, nuevoSegmentoGral);
    list_sort(tabla_segmentos, ordenar_segmentos_por_base);

    //cambiar base en el segmento
    segmento->base = baseAsignar;

    return true;
}

void destruir_segmentoSwap(void *elem){
    t_segmentoSwap* s = (t_segmentoSwap*) elem;
    if(!s) return;
    list_destroy(s->bloques);
    free(s);
}

void destruir_procesoSwap(void* elem){
    t_procesoSwap* p = (t_procesoSwap*) elem;
    if(!p) return;
    list_destroy_and_destroy_elements(p->segmentos, destruir_segmentoSwap);
    free(p);
}