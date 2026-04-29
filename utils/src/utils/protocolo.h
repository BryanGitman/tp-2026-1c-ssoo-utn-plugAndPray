#ifndef PROTOCOLO_H
#define PROTOCOLO_H
#include <utils/hello.h>

int parse_size_t_safe(const char* str, size_t* out);

// Códigos de operación que viajan en los sockets
// Sirven para identificar qué tipo de mensaje es

enum op_code {
    // Mensajes genéricos
    OP_MENSAJE,   // string genérico (enviar_mensaje / recibir_mensaje)
    OP_TIPO_SLEEP,   // tipos de IO (IO -> scheduler -> CPU) v v v
    OP_TIPO_STDIN,
    OP_TIPO_STDOUT,

    // Worker <-> Storage
    OP_PEDIR_TAM_BLOQUE,   // Worker -> Storage: pide BLOCK_SIZE
    OP_RESP_TAM_BLOQUE  = 5,   // Storage -> Worker: responde BLOCK_SIZE (int)

    // Handshakes de identidad
    OP_HELLO_SCHEDULER      = 10,  // cliente avisa que es Kernel Scheduler
    OP_HELLO_IO     = 11,  // cliente avisa que es IO
    OP_HELLO_CPU    =12, //cliente avisa que es CPU
    OP_BYE_IO = 13, // cliente avisa al kernel que IO termino
    OP_HELLO_SWAP,  //cliente avisa que es SWAP
    OP_HELLO_STICK, //cliente avisa que es Memory Stick
    OP_CONECTATE_A_STICK,

    // CPU <-> Scheduler (envío de ID de CPU)
    OP_CPU_ID        = 2001, // CPU -> Scheduler: envía int id_cpu
    OP_ENVIAR_PID = 2002, // SChdeuler -> CPU: envia PID
    OP_PEDIR_CONTEXTO = 2003, // CPU -> Kernel Memory: pide contexto
    OP_SYSCALL_CPU = 2004, // cpu -> scheduler: cpu le manda la instruccion del proceso a scheduler
    OP_DEVOLVER_CONTEXTO = 2005, // CPU -> Kernel Scheduler: devuelve contexto en caso de interrupcion
    OP_INTERRUPCION = 2006, // Kernel Scheduler -> CPU
    OP_FETCH = 2007, // CPU -> Kernel Memory: pide siguiente instruccion

    //Memory Stick
    OP_STICK_CONFIG = 3001, //Stick -> Memory: envía el tamaño y el puerto

    //Swap
    OP_SWAP_SIZES = 4001, //Swap -> Memory: envía su tamaño y el del bloque

    // Scheduler
    OP_ENVIAR_PCB = 5001, // Scheduler -> CPU: envia el pcb a cpu
    OP_BSOD = 5002, // Scheduler -> scheduler le envia a cpu que desaloje todas las cpus
    OP_FINALIZAR_PROCESO = 5003, // Scheduler -> Memory => scheduler le envia la notif a memory para que finalice el proceso
    OP_INTERRUPT =  5004, // Scheduler -> Cpu => scheduler le envia la interrupcion a CPU
    OP_ENVIAR_PROCESO_NUEVO = 5005, // Scheduler -> Memory: envia el pid y el path del archivo de instrucciones del proceso nuevo :D

    // IO
    OP_ID_IO = 6001, // IO -> Scheduler: envía tipo + id de IO

    // Memory
    OP_ENVIAR_CONTEXTO = 7001, // Memory -> CPU: envía contexto de ejecucion (same para CPU -> Memory)
    OP_ENVIAR_INSTRUCCION = 7002, // Memory -> CPU: envía siguiente intrucción
    OP_ATENDER_CORRUPCION = 7003, // Memory -> Scheduler => memory le envia a scheduler de atender corrupcion de memoria
};

// Códigos de operación para los mensajes entre procesos
//INSTRUCCIONES
#define OP_CREATE           100
#define OP_TRUNCATE         102
#define OP_WRITE            103
#define OP_READ             104
#define OP_TAG              105
#define OP_COMMIT           106
#define OP_FLUSH            107
#define OP_DELETE           108
#define OP_END              109

// Respuestas
#define OP_RESP_OK          100
#define OP_RESP_ERROR       101

//planificacion master
#define OP_DESALOJAR_QUERY  301   // Master a Worker
#define OP_QUERY_DESALOJADA 302   // Worker a Master devuelve PC y qid desalojado
#define OP_REANUDAR_QUERY   303   // Master a Worker para reanudar desde PC
#define OP_QUERY_DESCONECTADA 304 // Master a Worker notifica que el Query Control se desconectó
#define OP_ESTADO_PAUSADO 305


#define OP_RESP_READ_OK   1020
#define OP_RESP_READ_ERR  1021
#define OP_FIN_QUERY  500




#endif