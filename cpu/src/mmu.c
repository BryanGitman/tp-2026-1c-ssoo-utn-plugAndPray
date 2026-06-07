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