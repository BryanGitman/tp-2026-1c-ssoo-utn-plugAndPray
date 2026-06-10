#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <cpu_ciclo_instruccion.h>

//funcion para FETCH
char* fetch(int socket_memory, uint32_t pid, uint32_t pc) {
    // crear paquete
    t_paquete* paquete = crear_paquete();
    paquete->codigo_operacion = OP_FETCH;
    // agregar datos
    agregar_a_paquete(paquete, &pid, sizeof(uint32_t));
    agregar_a_paquete(paquete, &pc, sizeof(uint32_t));
    // enviar
    enviar_paquete(paquete, socket_memory);
    eliminar_paquete(paquete);

    sem_wait(&sem_instruccion_lista);

    pthread_mutex_lock(&mutex_instruccion);
    char* instruccion = instruccion_compartida;
    instruccion_compartida = NULL;
    pthread_mutex_unlock(&mutex_instruccion);

    loggear_info(logger, &mutex_logger, "## PID: %u - FETCH - Program Counter: %u", pid, pc); // LOG OBLIGATORIO
    loggear_info(logger, &mutex_logger, "## PID: %u - FETCH - Program Counter: %u - Instruccion: %s", pid, pc, instruccion);
    return instruccion; // instruccion formato string para DECODE
// se debe liberar free(instruccion); luego de usarla
}

// funcion para destruir instruccion 
void destruir_instruccion(t_instruccion_decodificada* instr){
    if(instr->operando1)
        free(instr->operando1);
    if(instr->operando2)
        free(instr->operando2);

    instr->operando1 = NULL;
    instr->operando2 = NULL;
}

// funcion para DECODE: identificar que instruccion es ese string y si tiene operandos guardarlos para la ejecucion
t_instruccion_decodificada decode(char* instruccion_string) {
    t_instruccion_decodificada instr;
    instr.tipo = INSTR_DESCONOCIDA;
    instr.operando1 = NULL;
    instr.operando2 = NULL;

    char* saveptr;
    char* copia = strdup(instruccion_string); // se hace una copia del string original
    char* nombreInstruccion = strtok_r(copia, " ", &saveptr); // separo la primer palabra

    // identicicamos la instruccion: si coincide -> asigno un enum
    if( strcmp(nombreInstruccion, "NOOP") == 0) 
        instr.tipo = INSTR_NOOP;
    else if( strcmp(nombreInstruccion, "SET") == 0) 
        instr.tipo = INSTR_SET;
    else if( strcmp(nombreInstruccion, "MOV_IN") == 0) 
        instr.tipo = INSTR_MOV_IN;
    else if( strcmp(nombreInstruccion, "MOV_OUT") == 0) 
        instr.tipo = INSTR_MOV_OUT;
    else if( strcmp(nombreInstruccion, "SUM") == 0) 
        instr.tipo = INSTR_SUM;
    else if( strcmp(nombreInstruccion, "SUB") == 0) 
        instr.tipo = INSTR_SUB;
    else if( strcmp(nombreInstruccion, "JNZ") == 0) 
        instr.tipo = INSTR_JNZ;
    else if( strcmp(nombreInstruccion, "COPY_MEM") == 0) 
        instr.tipo = INSTR_COPY_MEM;
    else if( strcmp(nombreInstruccion, "MUTEX_CREATE") == 0) 
        instr.tipo = INSTR_MUTEX_CREATE;
    else if( strcmp(nombreInstruccion, "MUTEX_LOCK") == 0) 
        instr.tipo = INSTR_MUTEX_LOCK;
    else if( strcmp(nombreInstruccion, "MUTEX_UNLOCK") == 0) 
        instr.tipo = INSTR_MUTEX_UNLOCK;
    else if( strcmp(nombreInstruccion, "MEM_ALLOC") == 0) 
        instr.tipo = INSTR_MEM_ALLOC;
    else if( strcmp(nombreInstruccion, "MEM_FREE") == 0) 
        instr.tipo = INSTR_MEM_FREE;
    else if( strcmp(nombreInstruccion, "SLEEP") == 0) 
        instr.tipo = INSTR_SLEEP;
    else if( strcmp(nombreInstruccion, "STDOUT") == 0) 
        instr.tipo = INSTR_STDOUT;
    else if( strcmp(nombreInstruccion, "STDIN") == 0) 
        instr.tipo = INSTR_STDIN;
    else if( strcmp(nombreInstruccion, "INIT_PROC") == 0) 
        instr.tipo = INSTR_INIT_PROC;
    else if( strcmp(nombreInstruccion, "EXIT") == 0) 
        instr.tipo = INSTR_EXIT;
    else loggear_error(logger, &mutex_logger, "DECODE - Instruccion desconocida: %s", nombreInstruccion);

    // segun la instruccion cuantos operandos tiene
    switch(instr.tipo) { 
        // sin operandos
        case INSTR_NOOP: 
        case INSTR_EXIT:
            break;
        // con 1 operando
        case INSTR_MOV_IN:
        case INSTR_MOV_OUT:
        case INSTR_COPY_MEM:
        case INSTR_MUTEX_CREATE:
        case INSTR_MUTEX_LOCK:
        case INSTR_MUTEX_UNLOCK:
        case INSTR_MEM_FREE:
        case INSTR_SLEEP:
            instr.operando1 = strdup(strtok_r(NULL, " ", &saveptr)); // lee la siguiente palabra y copia el dato en operando1
            break;
        // con 2 operandos
        case INSTR_SET:
        case INSTR_SUM:
        case INSTR_SUB:
        case INSTR_JNZ:
        case INSTR_MEM_ALLOC:
        case INSTR_STDOUT:
        case INSTR_STDIN:
        case INSTR_INIT_PROC:
            instr.operando1 = strdup(strtok_r(NULL, " ", &saveptr)); // "
            instr.operando2 = strdup(strtok_r(NULL, " ", &saveptr)); // " en operando2
            break;

        default:
            loggear_error(logger, &mutex_logger, "DECODE - Tipo de instruccion desconocida");
            break;
    }

    free(copia); // ya no necesitas la copia, la liberas
    return instr; // devuelve la struct instruccion ya decodificada
    // luego de usarla en ejecutar_instruccion, debe ser liberada destruir_instruccion(&instr)
}

// funciones para EXECUTE: -si es syscall->kernel scheduler, sino -ejecutar instruccion

// si la instruccion es una syscall -> Kernel Scheduler-----------------------------------------------------
void syscall_avisar_scheduler_y_devolver_contexto(uint32_t pid, t_instruccion_decodificada instr, t_contexto_ejecucion* contexto, int socket_scheduler_peticiones) {
    t_paquete* paquete = crear_paquete();
    paquete->codigo_operacion = OP_SYSCALL_MAS_CONTEXTO;

    // avisar tipo de syscall -----
    agregar_a_paquete(paquete, &pid, sizeof(uint32_t)); // pid
    agregar_a_paquete(paquete, &instr.tipo, sizeof(tipo_instruccion));// que tipo de syscall es
    
      if (instr.tipo == INSTR_STDIN || instr.tipo == INSTR_STDOUT) { // usan registros ej STDOUT(AX, BX)->(dirlogica, tamaño) se leen sus valores reales y se envian como numeros 
        uint32_t dir_logica = leer_registro(instr.operando1, contexto->registros);
        uint32_t tamanio = leer_registro(instr.operando2, contexto->registros);
        uint32_t dir_fisica = mmu_traducir_dl_df(dir_logica, tamanio, contexto);
        agregar_a_paquete(paquete, &dir_fisica, sizeof(uint32_t));
        agregar_a_paquete(paquete, &tamanio, sizeof(uint32_t));
    }
    else // para las de mas syscalls
    {
    if(instr.operando1)// si existe, lo agrega
        agregar_a_paquete(paquete, instr.operando1, strlen(instr.operando1) + 1);
    if(instr.operando2)
        agregar_a_paquete(paquete, instr.operando2, strlen(instr.operando2) + 1);
    }
    // devuelve contexto -----
    agregar_a_paquete(paquete, &contexto->pid, sizeof(uint32_t)); // pid
    agregar_a_paquete(paquete, contexto->registros, sizeof(t_registros)); // registros

    // cantidad de segmentos
    int cant_segmentos = list_size(contexto->tabla_segmentos);
    agregar_a_paquete(paquete, &cant_segmentos, sizeof(int));

    // loop para cada segmento
    for(int i = 0; i < cant_segmentos; i++) {
        t_segmento* seg = list_get(contexto->tabla_segmentos, i);
        agregar_a_paquete(paquete, seg, sizeof(t_segmento));
    }

    enviar_paquete(paquete, socket_scheduler_peticiones);
    eliminar_paquete(paquete);

    loggear_info(logger, &mutex_logger, "PID: %u - Aviso Syscall + Contexto devuelto al Kernel Scheduler(peticiones) (PC=%u)", contexto->pid, contexto->registros->PC);
}

bool es_syscall(tipo_instruccion tipo) {
    switch(tipo) {
        case INSTR_MUTEX_CREATE:
        case INSTR_MUTEX_LOCK:
        case INSTR_MUTEX_UNLOCK:
        case INSTR_MEM_ALLOC:
        case INSTR_MEM_FREE:
        case INSTR_SLEEP:
        case INSTR_STDOUT:
        case INSTR_STDIN:
        case INSTR_INIT_PROC:
        case INSTR_EXIT:
            return true;
        default:
            return false;
    }
}

// funciones auxiliares para ejecutar instrucciones--------------------------------

/* funcion: dado el nombre del registro devuelve un puntero a su valor en registros (para MOV_IN, MOV_OUT)??
void* obtener_registro(char* nombre, t_registros* registros) {
    if( strcmp(nombre, "AX") == 0) 
        return &registros->AX;

    if( strcmp(nombre, "BX") == 0) 
        return &registros->BX;

    if( strcmp(nombre, "CX") == 0) 
        return &registros->CX;

    if( strcmp(nombre, "DX") == 0) 
        return &registros->DX;

    if( strcmp(nombre, "EAX") == 0) 
        return &registros->EAX;

    if( strcmp(nombre, "EBX") == 0) 
        return &registros->EBX;

    if( strcmp(nombre, "ECX") == 0) 
        return &registros->ECX;

    if( strcmp(nombre, "EDX") == 0) 
        return &registros->EDX;

    if( strcmp(nombre, "SI") == 0) 
        return &registros->SI;

    if( strcmp(nombre, "DI") == 0) 
        return &registros->DI;

    loggear_error(logger, &mutex_logger, "Registro desconocido: %s", nombre);
    return NULL;
}*/

// funcion: dado el nombre del registro devuelve su valor como uint32_t
uint32_t leer_registro(char* nombre, t_registros* registros) { // ej leer_registro("AX", registros);  es lo mismo que: registros->AX;
    if( strcmp(nombre, "AX") == 0) 
        return registros->AX;

    if( strcmp(nombre, "BX") == 0) 
        return registros->BX;

    if( strcmp(nombre, "CX") == 0) 
        return registros->CX;

    if( strcmp(nombre, "DX") == 0) 
        return registros->DX;

    if( strcmp(nombre, "EAX") == 0) 
        return registros->EAX;

    if( strcmp(nombre, "EBX") == 0) 
        return registros->EBX;

    if( strcmp(nombre, "ECX") == 0) 
        return registros->ECX;

    if( strcmp(nombre, "EDX") == 0) 
        return registros->EDX;

    if( strcmp(nombre, "SI") == 0) 
        return registros->SI;

    if( strcmp(nombre, "DI") == 0) 
        return registros->DI;
    
    if(strcmp(nombre, "PC") == 0) 
        return registros->PC;

    loggear_error(logger, &mutex_logger, "Registro desconocido: %s", nombre);
    return 0;
}

// funcion: escribe un valor en el registro dado su nombre
void escribir_registro(char* nombre, uint32_t valor, t_registros* registros) { // ej escribir_registro("AX", 10, registros);  es lo mismo que: registros->AX = 10;
    if( strcmp(nombre, "AX") == 0){
        registros->AX = (uint8_t)valor; 
        return;
    }
    if( strcmp(nombre, "BX") == 0){
        registros->BX = (uint8_t)valor; 
        return; 
    }
    if( strcmp(nombre, "CX") == 0){
        registros->CX = (uint8_t)valor; 
        return; 
    }
    if( strcmp(nombre, "DX") == 0){
        registros->DX = (uint8_t)valor; 
        return;
    }
    if( strcmp(nombre, "EAX") == 0){
        registros->EAX = valor; 
        return; 
    }
    if( strcmp(nombre, "EBX") == 0){
        registros->EBX = valor; 
        return; 
    }
    if( strcmp(nombre, "ECX") == 0){
        registros->ECX = valor; 
        return; 
    }
    if( strcmp(nombre, "EDX") == 0){
        registros->EDX = valor; 
        return;
    }
    if( strcmp(nombre, "SI") == 0){
        registros->SI = valor; 
        return; 
    }
    if( strcmp(nombre, "DI") == 0){
        registros->DI = valor; 
        return;
    }
    if( strcmp(nombre, "PC") == 0){ 
        registros->PC = valor; 
        return; 
    }
    loggear_error(logger, &mutex_logger, "Registro desconocido: %s", nombre);
}

// devuelve el tamaño en bytes del registro segun su tipo
// AX, BX, CX, DX -> 1 byte (uint8_t)
// EAX, EBX, ECX, EDX, SI, DI -> 4 bytes (uint32_t)
static uint32_t tamanio_registro(char* nombre) {
    if (strcmp(nombre, "AX") == 0 || strcmp(nombre, "BX") == 0 ||
        strcmp(nombre, "CX") == 0 || strcmp(nombre, "DX") == 0)
        return sizeof(uint8_t);
    return sizeof(uint32_t);
}

// instrucciones que si puede ejecutar
void ejecutar_noop(uint32_t pid) {
    // Instruccion No Operation: no hace nada, solo consume el tiempo del ciclo de instruccion
    loggear_info(logger, &mutex_logger, "## PID: %u - Ejecutando: NOOP", pid); // LOG OBLIGATORIO
}

void ejecutar_set(char* operando1, char* operando2, t_registros* registros, uint32_t pid) {
    // asigna al registro(operando1), el valor(operando2) pasado como parametro
    uint32_t valor = (uint32_t) atoi(operando2);
    escribir_registro(operando1, valor, registros);
    loggear_info(logger, &mutex_logger, "## PID: %u - Ejecutando: SET - %s %u", pid, operando1, valor); // LOG OBLIGATORIO
}

void ejecutar_mov_in(char* operando1, t_contexto_ejecucion* contexto, t_list* sockets_sticks, int socket_scheduler_peticiones) {
 // MOV_IN (Registro Datos): Lee el valor de memoria correspondiente a la Direccion Logica que se encuentra en el Registro SI y lo almacena en el Registro Datos
    
    uint32_t dir_logica = leer_registro("SI", contexto->registros);
    uint32_t tamanio = tamanio_registro(operando1); // 1 byte si AX..DX, 4 bytes si EAX..EDX/SI/DI

    // paso 1: traducir dir logica a dir fisica
    uint32_t dir_fisica = mmu_traducir_dl_df(dir_logica, tamanio, contexto);
    if (dir_fisica == UINT32_MAX) {
        interrupcion_avisar_scheduler_y_devolver_contexto(socket_scheduler_peticiones, contexto, MOTIVO_SEG_FAULT);
        return;
    }

    // paso 2: obtener lista de accesos por stick
    t_list* accesos = mmu_traducir_df_definitiva(dir_fisica, tamanio, contexto);
    if (accesos == NULL) {
        interrupcion_avisar_scheduler_y_devolver_contexto(
            socket_scheduler_peticiones, contexto, MOTIVO_SEG_FAULT);
        return;
    }

    // paso 3: leer bytes de cada stick y ensamblar el valor final
    uint32_t valor = 0;
    uint32_t shift = 0;
    for (int i = 0; i < list_size(accesos); i++) {
        t_acceso_fisico* ac = list_get(accesos, i);
        int sock_stick = (intptr_t) list_get(sockets_sticks, ac->id_stick);

        // enviar pedido de lectura al stick
        t_paquete* p = crear_paquete();
        p->codigo_operacion = OP_LEER_STICK;
        agregar_a_paquete(p, &contexto->pid, sizeof(uint32_t));
        agregar_a_paquete(p, &ac->offset_stick, sizeof(uint32_t));
        agregar_a_paquete(p, &ac->size_en_este_stick, sizeof(uint32_t));
        enviar_paquete(p, sock_stick);
        eliminar_paquete(p);

        // recibir bytes leidos del stick
        t_list* respuesta = recibir_paquete(sock_stick);
        uint8_t* bytes = list_get(respuesta, 0);
        memcpy((uint8_t*)&valor + shift, bytes, ac->size_en_este_stick);
        shift += ac->size_en_este_stick;
        list_destroy_and_destroy_elements(respuesta, free);
    }

    // paso 4: guardar el valor leido en el Registro Datos
    // escribir_registro hace el cast correcto: trunca a uint8_t si es AX/BX/CX/DX
    escribir_registro(operando1, valor, contexto->registros);
    mmu_liberar_accesos(accesos);
    loggear_info(logger, &mutex_logger, "## PID: %u - Ejecutando: MOV_IN - %s", contexto->pid, operando1); // LOG OBLIGATORIO

}
    
    

void ejecutar_mov_out(char* operando1, t_contexto_ejecucion* contexto, t_list* sockets_sticks, int socket_scheduler_peticiones) {
    // MOV_OUT (Registro Datos): Lee el valor del Registro Datos y lo escribe en la direccion fisica de memoria obtenida a partir de la Direccion Logica almacenada en el Registro DI
    uint32_t dir_logica = leer_registro("DI", contexto->registros);
    uint32_t valor = leer_registro(operando1, contexto->registros);
    uint32_t tamanio = tamanio_registro(operando1); // mismo tamaño que el registro fuente

    // paso 1: traducir dir logica a dir fisica
    uint32_t dir_fisica = mmu_traducir_dl_df(dir_logica, tamanio, contexto);
    if (dir_fisica == UINT32_MAX) {
        interrupcion_avisar_scheduler_y_devolver_contexto(socket_scheduler_peticiones, contexto, MOTIVO_SEG_FAULT);
        return;
    }

    // paso 2: obtener lista de accesos por stick
    t_list* accesos = mmu_traducir_df_definitiva(dir_fisica, tamanio, contexto);
    if (accesos == NULL) {
        interrupcion_avisar_scheduler_y_devolver_contexto(socket_scheduler_peticiones, contexto, MOTIVO_SEG_FAULT);
        return;
    }

    // paso 3: escribir bytes en cada stick
    uint32_t shift = 0;
    for (int i = 0; i < list_size(accesos); i++) {
        t_acceso_fisico* ac = list_get(accesos, i);
        int sock_stick = (intptr_t) list_get(sockets_sticks, ac->id_stick);

        t_paquete* p = crear_paquete();
        p->codigo_operacion = OP_ESCRIBIR_STICK;
        agregar_a_paquete(p, &contexto->pid, sizeof(uint32_t));
        agregar_a_paquete(p, &ac->offset_stick,sizeof(uint32_t));
        agregar_a_paquete(p, &ac->size_en_este_stick, sizeof(uint32_t));
        agregar_a_paquete(p, (uint8_t*)&valor + shift, ac->size_en_este_stick);
        enviar_paquete(p, sock_stick);
        eliminar_paquete(p);

        shift += ac->size_en_este_stick;
    }

    mmu_liberar_accesos(accesos);
    loggear_info(logger, &mutex_logger, "## PID: %u - Ejecutando: MOV_OUT - %s", contexto ->pid, operando1); // LOG OBLIGATORIO

}
    
    

void ejecutar_sum(char* operando1, char* operando2, t_registros* registros, uint32_t pid) {
    // suma al registro destino(operando1) el registro origen(operando2) y deja el resultado en el registro destino(operando1)
    uint32_t destino = leer_registro(operando1, registros);
    uint32_t origen  = leer_registro(operando2, registros);
    escribir_registro(operando1, destino + origen, registros);
    loggear_info(logger, &mutex_logger, "## PID: %u - Ejecutando: SUM - %s %s", pid, operando1, operando2); // LOG OBLIGATORIO
}

void ejecutar_sub(char* operando1, char* operando2, t_registros* registros, uint32_t pid) {
    // resta al registro destino(operando1) el registro origen(operando2) y deja el resultado en el registro destino(operando1)
    uint32_t destino = leer_registro(operando1, registros);
    uint32_t origen  = leer_registro(operando2, registros);
    escribir_registro(operando1, destino - origen, registros);
    loggear_info(logger, &mutex_logger, "## PID: %u - Ejecutando: SUB - %s %s", pid, operando1, operando2); // LOG OBLIGATORIO
}

void ejecutar_jnz(char* operando1, char* operando2, t_registros* registros, uint32_t pid) {
    // si el valor del registro(operando1) es distinto de cero, actualiza el program counter (PC) al numero de instruccion(operando2) pasada por parametro
    uint32_t valor = leer_registro(operando1, registros);
    if(valor != 0)
        registros->PC = (uint32_t) atoi(operando2);
    loggear_info(logger, &mutex_logger, "## PID: %u - Ejecutando: JNZ - %s %s", pid, operando1, operando2); // LOG OBLIGATORIO
}

void ejecutar_copy_mem(char* operando1, t_contexto_ejecucion* contexto, t_list* sockets_sticks, int socket_scheduler_peticiones) {
    // COPY_MEM (Registro Tamaño): Toma la direccion apuntada por el registro SI y copia la cantidad de bytes indicadas en el registro tamaño a la posición de memoria apuntada por el registro DI
    uint32_t dir_origen  = leer_registro("SI", contexto->registros);
    uint32_t dir_destino = leer_registro("DI", contexto->registros);
    uint32_t tamanio     = leer_registro(operando1, contexto->registros); // valor del registro tamaño

    // paso 1: traducir origen
    uint32_t df_origen = mmu_traducir_dl_df(dir_origen, tamanio, contexto);
    if (df_origen == UINT32_MAX) {
        interrupcion_avisar_scheduler_y_devolver_contexto(socket_scheduler_peticiones, contexto, MOTIVO_SEG_FAULT);
        return;
    }
    t_list* accesos_origen = mmu_traducir_df_definitiva(df_origen, tamanio, contexto);
    if (accesos_origen == NULL) {
        interrupcion_avisar_scheduler_y_devolver_contexto(socket_scheduler_peticiones, contexto, MOTIVO_SEG_FAULT);
        return;
    }

    // paso 2: traducir destino
    uint32_t df_destino = mmu_traducir_dl_df(dir_destino, tamanio, contexto);
    if (df_destino == UINT32_MAX) {
        mmu_liberar_accesos(accesos_origen); // liberar antes de salir
        interrupcion_avisar_scheduler_y_devolver_contexto(socket_scheduler_peticiones, contexto, MOTIVO_SEG_FAULT);
        return;
    }
    t_list* accesos_destino = mmu_traducir_df_definitiva(df_destino, tamanio, contexto);
    if (accesos_destino == NULL) {
        mmu_liberar_accesos(accesos_origen); // liberar antes de salir
        interrupcion_avisar_scheduler_y_devolver_contexto(socket_scheduler_peticiones, contexto, MOTIVO_SEG_FAULT);
        return;
    }

    // paso 3: leer bytes del origen en un buffer intermedio
    uint8_t* buffer = malloc(tamanio);
    uint32_t shift = 0;
    for (int i = 0; i < list_size(accesos_origen); i++) {
        t_acceso_fisico* ac = list_get(accesos_origen, i);
        int sock_stick = (intptr_t) list_get(sockets_sticks, ac->id_stick);

        t_paquete* p = crear_paquete();
        p->codigo_operacion = OP_LEER_STICK;
        agregar_a_paquete(p, &contexto->pid,              sizeof(uint32_t));
        agregar_a_paquete(p, &ac->offset_stick,           sizeof(uint32_t));
        agregar_a_paquete(p, &ac->size_en_este_stick,     sizeof(uint32_t));
        enviar_paquete(p, sock_stick);
        eliminar_paquete(p);

        t_list* respuesta = recibir_paquete(sock_stick);
        uint8_t* bytes = list_get(respuesta, 0);
        memcpy(buffer + shift, bytes, ac->size_en_este_stick);
        shift += ac->size_en_este_stick;
        list_destroy_and_destroy_elements(respuesta, free);
    }

    // paso 4: escribir buffer en el destino
    shift = 0;
    for (int i = 0; i < list_size(accesos_destino); i++) {
        t_acceso_fisico* ac = list_get(accesos_destino, i);
        int sock_stick = (intptr_t) list_get(sockets_sticks, ac->id_stick);

        t_paquete* p = crear_paquete();
        p->codigo_operacion = OP_ESCRIBIR_STICK;
        agregar_a_paquete(p, &contexto->pid,              sizeof(uint32_t));
        agregar_a_paquete(p, &ac->offset_stick,           sizeof(uint32_t));
        agregar_a_paquete(p, &ac->size_en_este_stick,     sizeof(uint32_t));
        agregar_a_paquete(p, buffer + shift,              ac->size_en_este_stick);
        enviar_paquete(p, sock_stick);
        eliminar_paquete(p);

        shift += ac->size_en_este_stick;
    }

    free(buffer);
    mmu_liberar_accesos(accesos_origen);
    mmu_liberar_accesos(accesos_destino);
    loggear_info(logger, &mutex_logger, "## PID: %u - Ejecutando: COPY_MEM - %s", contexto->pid, operando1); // LOG OBLIGATORIO
}
    
    
    
void ejecutar_instruccion(t_instruccion_decodificada instr, t_contexto_ejecucion* contexto, int socket_scheduler_peticiones) {
    int sockets_sticks = 0;
    switch(instr.tipo) {
        case INSTR_NOOP:
            ejecutar_noop(contexto->pid);
            break;
        case INSTR_SET:
            ejecutar_set(instr.operando1, instr.operando2, contexto -> registros, contexto ->pid);
            break;
        case INSTR_MOV_IN:
            ejecutar_mov_in(instr.operando1, contexto, sockets_sticks, socket_scheduler_peticiones);
            break;
        case INSTR_MOV_OUT:
            ejecutar_mov_out(instr.operando1, contexto, sockets_sticks, socket_scheduler_peticiones);
            break;
        case INSTR_SUM:
            ejecutar_sum(instr.operando1, instr.operando2, contexto -> registros, contexto ->pid);
            break;
        case INSTR_SUB:
            ejecutar_sub(instr.operando1, instr.operando2, contexto -> registros, contexto ->pid);
            break;
        case INSTR_JNZ:
            ejecutar_jnz(instr.operando1, instr.operando2, contexto -> registros, contexto ->pid);
            break;
        case INSTR_COPY_MEM:
            ejecutar_copy_mem(instr.operando1, contexto, sockets_sticks, socket_scheduler_peticiones);
            break;
        default:
            loggear_error(logger, &mutex_logger, "PID: %u - Instruccion desconocida en EXECUTE", contexto ->pid);
            break;
    }
}


// funcion CHECK INTERRUPT: interrupcion -> si es respecto al pid que se esta ejecutando actualmente
        //funcion devolver_contexto() al kernel scheduler quien se lo manda al kernel memory 
        //falta funcion interrupcion_avisar_scheduler()

void interrupcion_avisar_scheduler_y_devolver_contexto(int socket_scheduler_peticiones, t_contexto_ejecucion* contexto, uint32_t motivo) {
    t_paquete* p = crear_paquete();
    p->codigo_operacion = OP_INTERRUPCION_MAS_CONTEXTO;

    agregar_a_paquete(p, &contexto->pid, sizeof(uint32_t));
    agregar_a_paquete(p, &motivo, sizeof(uint32_t));
    agregar_a_paquete(p, contexto->registros, sizeof(t_registros));

    int cant_segmentos = list_size(contexto->tabla_segmentos);
    agregar_a_paquete(p, &cant_segmentos, sizeof(int));
    for (int i = 0; i < cant_segmentos; i++) {
        t_segmento* seg = list_get(contexto->tabla_segmentos, i);
        agregar_a_paquete(p, seg, sizeof(t_segmento));
    }

    enviar_paquete(p, socket_scheduler_peticiones);
    eliminar_paquete(p);

    loggear_info(logger, &mutex_logger, "PID: %u - Interrupcion + Contexto devuelto al Scheduler (PC:%u)", contexto->pid, contexto->registros->PC);
}

void ciclo_instruccion(uint32_t pid, t_contexto_ejecucion* contexto, int socket_memory, int socket_scheduler_peticiones) {
    while(1) {
        // FETCH
        char* instruccion = fetch(socket_memory, pid, contexto->registros->PC);
        if(instruccion == NULL) 
            break;// corta el ciclo

        // DECODE
        t_instruccion_decodificada instr = decode(instruccion);
        free(instruccion);

        // EXECUTE
        if(es_syscall(instr.tipo)) {
            contexto->registros->PC++;
            syscall_avisar_scheduler_y_devolver_contexto(pid, instr, contexto, socket_scheduler_peticiones);

            destruir_instruccion(&instr);
            break; // corta el ciclo y espera nuevo PID del KS
        } else {
            uint32_t pc_antes_ejecucion = contexto->registros->PC;

            ejecutar_instruccion(instr, contexto->registros, pid);

            if(contexto->registros->PC == pc_antes_ejecucion) // si JNZ no se ejecuto no modifico el valor del PC
                contexto->registros->PC++; // solo suma si no fue syscall ni JNZ 
        }

        destruir_instruccion(&instr);

        // CHECK INTERRUPT algo asi?
        pthread_mutex_lock(&mutex_interrupcion);
        uint32_t motivo = motivo_interrupcion;
        motivo_interrupcion = 0;
        pthread_mutex_unlock(&mutex_interrupcion);
        if(motivo != 0) {
            loggear_info(logger, &mutex_logger, "## CPU - Interrupción DETECTADA en ciclo - Motivo: %u - PID: %u - PC: %u", motivo, pid, contexto->registros->PC);
            interrupcion_avisar_scheduler_y_devolver_contexto(socket_scheduler_peticiones, contexto, motivo);
            break; // corta el ciclo, espera nuevo PID
        }
    }
}