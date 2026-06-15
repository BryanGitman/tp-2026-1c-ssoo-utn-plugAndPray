#include <mmu.h>
#include <utils/estructuras.h>
#include <utils/protocolo.h>
#include <utils/hello.h>
#include <stdio.h>
#include <math.h>
#include <commons/log.h>

// agregar al contexto que le llega a cpu la tabla de sticks(deben estar en orden los tamaños de los sticks y continuos) 
// modificar en atender_memory case OP_ENVIAR_CONTEXTO depende como lo envie memory

extern t_log* logger;
extern pthread_mutex_t mutex_logger;

uint32_t mmu_traducir_dl_df(uint32_t dir_logica, uint32_t tamanio, t_contexto_ejecucion* contexto) { // tamanio de leer/escribir

    uint32_t tam_max = 0;// contexto->tam_max_segmento;

    // calcular numero de segmento y desplazamiento ---------------------
    uint32_t num_segmento = (uint32_t) floor( (double)dir_logica / tam_max);
    uint32_t desplazamiento_seg = dir_logica % tam_max;

    loggear_info(logger, &mutex_logger, "MMU - PID:%u - DirLogica:%u - NumSegmento:%u - DesplazamientoSeg:%u", contexto->pid, dir_logica, num_segmento, desplazamiento_seg);

    // buscar el numero de segmento en la tabla ------------------------------------
    t_segmento* seg = NULL; // inicializo puntero, si encuentro el segmento: seg apuntara a el

    // buscar el segmento por posicion en la tabla de segmentos enviado en el contexto
    // verifica que num_seg no salga de la tabla, que si exista en la tabla
    if (num_segmento >= (uint32_t)list_size(contexto->tabla_segmentos)) { 
        loggear_error(logger, &mutex_logger, "MMU - PID:%u - SEG_FAULT: segmento %u no existe en la tabla", contexto->pid, num_segmento);
        return NULL; // error SEG_FAULT
    }
    // si encontro el segmento, lo guarda en seg
    seg = list_get(contexto->tabla_segmentos, num_segmento); // obtengo el segmento en posicion num_seg

    if (seg == NULL) {
        loggear_error(logger, &mutex_logger, "MMU - PID:%u - SEG_FAULT: segmento %u no existe", contexto->pid, num_segmento);
        return NULL; // error SEG_FAULT
    }
//En caso de que el desplazamiento dentro del segmento sumado al tamaño a leer/escribir sea mayor al tamaño del segmento, debera devolverse SEG_FAULT
    // verificar que la lectura/escritura quede completamente dentro del segmento
    // seg->limite es el tamaño del segmento (no la dirección final)
    if (desplazamiento_seg + tamanio > seg->limite) {
        loggear_error(logger, &mutex_logger, "MMU - PID:%u - SEG_FAULT: desp(%u)+tam(%u)=%u > limite_seg(%u)", contexto->pid, desplazamiento_seg, tamanio, desplazamiento_seg + tamanio, seg->limite);
        return NULL; // SEG_FAULT
    }

    // calculamos direccion fisica = base del segmento + desplazamiento -------------------
    uint32_t dir_fisica = seg->base + desplazamiento_seg;

    loggear_info(logger, &mutex_logger, "MMU - PID:%u - DirFisica:%u (base:%u + desp:%u)", contexto->pid, dir_fisica, seg->base, desplazamiento_seg);
    return dir_fisica;
}

t_list* mmu_traducir_df_definitiva(uint32_t dir_fisica, uint32_t tamanio, t_contexto_ejecucion* contexto) {
    // distribuir en sticks (pueden ser varios si la op abarca mas de uno)
    // calcular direccion fisica posta posta -------------------------------------
    t_list* accesos = list_create(); // crear lista de accesos

    // cantidad de bytes que todavia faltan procesar
    uint32_t bytes_restantes  = tamanio;
    uint32_t dir_fisica_actual = dir_fisica; // dirFisica donde comienza la operacion

    // recorrer los sticks: mientras queden sticks y queden bytes por leer, seguimos
    for (int i = 0; i < list_size(contexto->tabla_sticks) && bytes_restantes > 0; i++) {
        t_stick_info* st = list_get(contexto->tabla_sticks, i); // obtengo el stick actual

        uint32_t inicio_stick = 0; // acumulado: inicio del stick i en el espacio físico global
        // suma los tamaños de los sticks anteriores
        for (int j = 0; j < i; j++)
            inicio_stick += ((t_stick_info*)list_get(contexto->tabla_sticks, j))->stick_tam;
        
        uint32_t fin_stick = inicio_stick + st->stick_tam;

        // la direccion esta despues de este stick?
        if (dir_fisica_actual >= fin_stick)
            continue; // todavía no llegamos a este stick, ej dir_fisica_actual = 2500, fin_stick = 1000 =>  2500 >= 1000 True continue
        if (dir_fisica_actual < inicio_stick) 
            break; // ya pasamos (no debería ocurrir, la direccion fisica quedo antes del comienzo del stick) 
// --------------------- ver que onda la logica del offset
        uint32_t offset_en_stick  = dir_fisica_actual - inicio_stick;
        uint32_t bytes_disponibles = fin_stick - dir_fisica_actual;
        uint32_t bytes_este_stick  = bytes_disponibles < bytes_restantes ? bytes_disponibles : bytes_restantes;

        t_acceso_fisico* ac = malloc(sizeof(t_acceso_fisico));
        ac->dir_fisica = dir_fisica_actual;
        ac->offset_stick = offset_en_stick;
        ac->id_stick = i;
        ac->size_en_este_stick = bytes_este_stick;
        list_add(accesos, ac);

        dir_fisica_actual += bytes_este_stick;
        bytes_restantes -= bytes_este_stick;
    }

    if (bytes_restantes > 0) {
        // La dirección fisica cayo fuera del espacio total de sticks
        loggear_error(logger, &mutex_logger, "MMU - PID:%u - DirFisica:%u fuera del espacio de sticks", contexto->pid, dir_fisica);
        mmu_liberar_accesos(accesos);
        return NULL;
    }

    return accesos;
}

void mmu_liberar_accesos(t_list* accesos) {
    if (accesos)
        list_destroy_and_destroy_elements(accesos, free);
}

uint32_t max(uint32_t a, uint32_t b) { return a > b ? a : b; }
uint32_t min(uint32_t a, uint32_t b) { return a < b ? a : b; }

void* leer_memoria(t_segmento* segmento, t_list* listaSticks, pthread_mutex_t* mutexListaSticks) {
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

void escribir_memoria(t_segmento* segmento, void* buffer, t_list* listaSticks, pthread_mutex_t* mutexListaSticks) {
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