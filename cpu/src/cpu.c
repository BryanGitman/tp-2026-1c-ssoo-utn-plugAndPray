#include <utils/hello.h>
#include <utils/protocolo.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <commons/log.h>
#include <commons/config.h>
#include <pthread.h>
#include <unistd.h>

#include <cpu_registros.h>
#include <cpu_instrucciones.h>


static void uso(const char* prog){
    fprintf(stderr, "Uso: %s <cpu.config> <identificador>\n", prog);
}

// Funcion para enviar handshake + id
void enviar_handshake_id_cpu(int socket, uint32_t id_cpu){ 
    int op_hello_cpu = OP_HELLO_CPU;
    send(socket, &op_hello_cpu, sizeof(op_hello_cpu), 0);

    t_paquete* p = crear_paquete();
    p->codigo_operacion = OP_CPU_ID;
    agregar_a_paquete(p, &id_cpu, sizeof(uint32_t));
    enviar_paquete(p, socket);
    eliminar_paquete(p);
}

// funcion Scheduler manda el PID 
int recibir_pid(int socket_scheduler) {
    int cod_op = recibir_operacion(socket_scheduler);
    if (cod_op != OP_ENVIAR_PCB) {
        log_error(logger, "Error: se recibio %d, se esperaba recibir OP_ENVIAR_PCB", cod_op);
        return -1;
    }

    t_list* campos = recibir_paquete(socket_scheduler);
    uint32_t pid = *(uint32_t*) list_get(campos, 0);
    log_info(logger, "PID: %u - Recibido desde Kernel Scheduler", pid);
    list_destroy_and_destroy_elements(campos, free);
    return pid;
}

// funcion pedir contexto(registros, tabla segmentos) al kernel memory
t_contexto_ejecucion* pedir_contexto(int socket_memory, uint32_t pid) {
    // enviar pedido: OP + PID
    t_paquete* p = crear_paquete();
    p->codigo_operacion = OP_PEDIR_CONTEXTO;
    agregar_a_paquete(p, &pid, sizeof(uint32_t));
    enviar_paquete(p, socket_memory);
    eliminar_paquete(p);

    // recibir respuesta del Kernel Memory
    int cod_op = recibir_operacion(socket_memory);
    if (cod_op != OP_ENVIAR_CONTEXTO) {
        log_error(logger, "Error: se recibio %d, se esperaba recibir OP_ENVIAR_CONTEXTO", cod_op);
        return NULL;
    }

    int size = 0;
    void* buffer = recibir_buffer(&size, socket_memory);
    int offset = 0; // variable para caminar el buffer byte a byte

    // crear struct para contexto que recibes
    t_contexto_ejecucion* contexto = malloc(sizeof(t_contexto_ejecucion));
    contexto->registros = malloc(sizeof(t_registros)); // reservas memoria para registros
    contexto->tabla_segmentos = list_create(); // se crea lista vacia para segmentos

    // copio pid del buffer a nuestro struct
    memcpy(&contexto->pid, buffer + offset, sizeof(uint32_t));
    offset += sizeof(uint32_t); // avanzo cursor

    // copio todo struct registros
    memcpy(contexto->registros, buffer + offset, sizeof(t_registros));
    offset += sizeof(t_registros);

    // copio el numero, la cantidad de segmentos
    int cant_segmentos;
    memcpy(&cant_segmentos, buffer + offset, sizeof(int));
    offset += sizeof(int);

    // loop por cada segmento
    for (int i = 0; i < cant_segmentos; i++) {
        t_segmento* seg = malloc(sizeof(t_segmento)); // reserva memoria para un segmento
        memcpy(seg, buffer + offset, sizeof(t_segmento)); // copio datos del buffer
        offset += sizeof(t_segmento);
        list_add(contexto->tabla_segmentos, seg); // lo agrego a la lista
    }

    free(buffer);

    log_info(logger, "PID: %u - Contexto recibido (PC=%u)", pid, contexto->registros->PC); // PC inicial
    return contexto;
// se debe eliminar_contexto(contexto); luego de usarla
}

void eliminar_contexto(t_contexto_ejecucion* unContexto) {
    free(unContexto->registros);
    list_destroy_and_destroy_elements(unContexto->tabla_segmentos, free);
    free(unContexto);
}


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
    // recibir respuesta
    int cod_op = recibir_operacion(socket_memory);
    if (cod_op != OP_FETCH) { // nose que nombre de op le pondra kernel memory
        log_error(logger, "Error: FETCH - Código de operación invalido");
        return NULL;
    }
    // recibir instrucción
    char* instruccion = recibir_mensaje(socket_memory);
    log_info(logger, "## PID: %u - FETCH - Program Counter: %u - Instruccion: %s", pid, pc, instruccion);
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
    else log_error(logger, "DECODE - Instruccion desconocida: %s", nombreInstruccion);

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
            log_error(logger, "DECODE - Tipo de instruccion desconocida");
            break;
    }

    free(copia); // ya no necesitas la copia, la liberas
    return instr; // devuelve la struct instruccion ya decodificada
    // luego de usarla en ejecutar_instruccion, debe ser liberada destruir_instruccion(&instr)
}

// funciones para EXECUTE: -si es syscall->kernel scheduler, sino -ejecutar instruccion

// si la instruccion es una syscall -> Kernel Scheduler
void syscall_avisar_scheduler(t_instruccion_decodificada instr, int socket_scheduler) {
    t_paquete* paquete = crear_paquete();
    paquete->codigo_operacion = OP_SYSCALL_CPU;
    agregar_a_paquete(paquete, &instr.tipo, sizeof(tipo_instruccion)); // que tipo de syscall es
    if(instr.operando1) // si existe, lo agrega
        agregar_a_paquete(paquete, instr.operando1, strlen(instr.operando1) + 1);
    if(instr.operando2) 
        agregar_a_paquete(paquete, instr.operando2, strlen(instr.operando2) + 1);
    enviar_paquete(paquete, socket_scheduler);
    eliminar_paquete(paquete);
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

// instrucciones que si puede ejecutar
void ejecutar_noop() {
    // Instruccion No Operation: no hace nada, solo consume el tiempo del ciclo de instruccion
}

void ejecutar_set(char* operando1, char* operando2, t_registros* regs) {
    // asigna al registro, el valor pasado como parametro
}

void ejecutar_mov_in(char* operando1, t_registros* regs) {
    //(falta MMU)  
}

void ejecutar_mov_out(char* operando1, t_registros* regs) {
    //(falta MMU)
}

void ejecutar_sum(char* operando1, char* operando2, t_registros* regs) {
    // suma al registro destino el registro origen y deja el resultado en el registro destino
}

void ejecutar_sub(char* operando1, char* operando2, t_registros* regs) {
    // resta al registro destino el registro origen y deja el resultado en el registro destino
}

void ejecutar_jnz(char* operando1, char* operando2, t_registros* regs) {
    // si el valor del registro es distinto de cero, actualiza el program counter (PC) al numero de instruccion pasada por parametro
}

void ejecutar_copy_mem(char* operando1, t_registros* regs) {
    //(falta MMU)
}

void ejecutar_instruccion(t_instruccion_decodificada instr, t_registros* regs, uint32_t pid) {
    switch(instr.tipo) {
        case INSTR_NOOP:
            ejecutar_noop();
            break;
        case INSTR_SET:
            ejecutar_set(instr.operando1, instr.operando2, regs);
            break;
        case INSTR_MOV_IN:
            ejecutar_mov_in(instr.operando1, regs);
            break;
        case INSTR_MOV_OUT:
            ejecutar_mov_out(instr.operando1, regs);
            break;
        case INSTR_SUM:
            ejecutar_sum(instr.operando1, instr.operando2, regs);
            break;
        case INSTR_SUB:
            ejecutar_sub(instr.operando1, instr.operando2, regs);
            break;
        case INSTR_JNZ:
            ejecutar_jnz(instr.operando1, instr.operando2, regs);
            break;
        case INSTR_COPY_MEM:
            ejecutar_copy_mem(instr.operando1, regs);
            break;
        default:
            log_error(logger, "PID: %u - Instruccion desconocida en EXECUTE", pid);
            break;
    }
}

// funcion EXECUTE
void execute(t_instruccion_decodificada instr, t_registros* regs, uint32_t pid, int socket_scheduler) {
    if(es_syscall(instr.tipo)) {
        syscall_avisar_scheduler(instr, socket_scheduler);
    } else {
        ejecutar_instruccion(instr, regs, pid);
    }
}


// variables globales necesarias para que los hilos accedan a ip puerto e id
static char* ip_scheduler;
static char* puerto_scheduler;
static char* ip_memory;
static char* puerto_memory;
static char* ip_memorystick;
static char* puerto_memorystick;
static uint32_t id_cpu;

static int correr = 1;

// funciones atender servidores
void *atender_scheduler(void *arg)
{
    int socket_scheduler = (intptr_t) arg;
 
    // espera recibir un PID del scheduler
    while(1){
        int cod_op=recibir_operacion(socket_scheduler); 
        if (cod_op <= 0) {
            log_error(logger, "Conexión cerrada por Kernel Scheduler");
            liberar_conexion(socket_scheduler);
            correr = 0;
            exit(EXIT_FAILURE);
            break;
        }

        switch (cod_op) {
            case OP_ENVIAR_PID: {
                uint32_t pid = recibir_pid(socket_scheduler);
                //t_registros contexto = pedir_contexto(socket_memory, pid);

                break;  


            }
            //cases para operaciones 
            
            default:
                log_warning(logger, "Operación desconocida: %d", cod_op);
                break;
        }
    }
 
    liberar_conexion(socket_scheduler);
    return EXIT_SUCCESS;
}

void *atender_memorystick(void *arg)
{
    int socket_memorystick = (intptr_t) arg;
 
    // atender mensajes del Memory Stick
    while(1){
        int cod_op=recibir_operacion(socket_memorystick); 
        if (cod_op <= 0) {
            log_error(logger, "Conexión cerrada por Memory Stick");
            liberar_conexion(socket_memorystick);
            break;
        }

        switch (cod_op) {
            //cases para operaciones 
            
            default:
                log_warning(logger, "Operación desconocida: %d", cod_op);
                break;
        }
    }
 
    liberar_conexion(socket_memorystick);
    return EXIT_SUCCESS;
}

void *atender_memory(void *arg)
{
    int socket_memory = (intptr_t) arg;
 
    // solicitarle contexto de ejecucion al Kernel Memory
    while(1){
        int cod_op=recibir_operacion(socket_memory); 

        if (cod_op <= 0) {
            log_error(logger, "Conexión cerrada por Kernel Memory");
            liberar_conexion(socket_memory);
            correr = 0;
            exit(EXIT_FAILURE);
            break;
        }

        switch (cod_op) {
            //cases para operaciones 
            case OP_CONECTATE_A_STICK:
                // Conexion con Memory Stick
                int socket_memorystick = crear_conexion(ip_memorystick, puerto_memorystick);

                if(socket_memorystick < 0){
                    log_error(logger, "No pude conectar a Memory Stick %s:%s", ip_memorystick, puerto_memorystick);
                    return EXIT_FAILURE;
                }
                log_info(logger, "Conectado a Memory Stick");

                // Handshake Memory Stick
                enviar_handshake_id_cpu(socket_memorystick, id_cpu);
                log_info(logger, "Handshake con Memory Stick en %s enviado (CPU_ID= %u)", puerto_memorystick, id_cpu);

                pthread_t hilo_memorystick;

                pthread_create(&hilo_memorystick, NULL, atender_memorystick, (void*)(intptr_t)socket_memorystick); // esto deberia pasar segun los sticks que entran y salen
                //por ahora, solo intenta conectarse a un stick cada vez que memory le dice que se conecte
                pthread_detach(hilo_memorystick);
                break;

            default:
                log_warning(logger, "Operación desconocida: %d", cod_op);
                break;
        }
    }
 
    liberar_conexion(socket_memory);
    return EXIT_SUCCESS;
}


//
int main(int argc, char** argv) {
    if(argc < 3){ uso(argv[0]); return EXIT_FAILURE; }

    const char* ruta_cfg   = argv[1]; // archivo de configuración
    const char* identificador = argv[2]; // identificador

//creamos el config
    t_config* cfg = config_create((char*)ruta_cfg);
    if(!cfg){ fprintf(stderr, "No pude abrir %s\n", ruta_cfg); return EXIT_FAILURE; }

    ip_scheduler       = config_get_string_value(cfg, "IP_SCHEDULE");
    puerto_scheduler   = config_get_string_value(cfg, "PUERTO_SCHEDULE");
    ip_memory          = config_get_string_value(cfg, "IP_MEMORY");
    puerto_memory      = config_get_string_value(cfg, "PUERTO_MEMORY");
    ip_memorystick     = config_get_string_value(cfg, "IP_MEMORY_STICK");
    puerto_memorystick = config_get_string_value(cfg, "PUERTO_MEMORY_STICK");

    logger = log_create("cpu.log", "CPU", true, LOG_LEVEL_DEBUG);

    id_cpu = (uint32_t) atoi(identificador);


    pthread_t hilo_scheduler, hilo_memory;

    // Conexion con Kernel SCheduler
    int socket_scheduler = crear_conexion(ip_scheduler, puerto_scheduler);

    if(socket_scheduler < 0){
        log_error(logger, "No pude conectar a Kernel Scheduler %s:%s", ip_scheduler, puerto_scheduler);
        return EXIT_FAILURE;
    }
    log_info(logger, "Conectado a Kernel Scheduler");

    // Handshake Kernel Schedule: identificarse como cpu y enviar identificador
    enviar_handshake_id_cpu(socket_scheduler, id_cpu);
    log_info(logger, "Handshake con Kernel Scheduler enviado (CPU_ID= %u)", id_cpu);

    pthread_create(&hilo_scheduler, NULL, atender_scheduler, (void*)(intptr_t)socket_scheduler);
    pthread_detach(hilo_scheduler);


    // Conexion con Kernel Memory
    int socket_memory = crear_conexion(ip_memory, puerto_memory);

    if(socket_memory < 0){
        log_error(logger, "No pude conectar a Kernel Memory %s:%s", ip_memory, puerto_memory);
        return EXIT_FAILURE;
    }
    log_info(logger, "Conectado a Kernel Memory");

    // Handshake Kernel Memory: tambien le envia su identificador
    enviar_handshake_id_cpu(socket_memory, id_cpu);
    log_info(logger, "Handshake con Kernel Memory enviado (CPU_ID= %u)", id_cpu);

    pthread_create(&hilo_memory, NULL, atender_memory, (void*)(intptr_t)socket_memory);
    pthread_detach(hilo_memory);

    while(correr)
    {

    }

    config_destroy(cfg);
    log_destroy(logger);
    return EXIT_SUCCESS;
}