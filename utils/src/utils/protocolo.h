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
    OP_HELLO_SCHEDULER_AVISOS      = 10,  // cliente avisa que es Kernel Scheduler
    OP_HELLO_SCHEDULER_PETICIONES = 11,  // cliente avisa que es Kernel Scheduler
    OP_HELLO_IO     = 12,  // cliente avisa que es IO
    OP_HELLO_CPU_PETICIONES = 13, //cliente avisa que es CPU
    OP_HELLO_CPU_INTERRUPCIONES = 14,
    OP_HELLO_CPU = 15,
    OP_BYE_IO = 16, // cliente avisa al kernel que IO termino
    OP_HELLO_SWAP,  //cliente avisa que es SWAP
    OP_HELLO_STICK, //cliente avisa que es Memory Stick
    OP_CONECTATE_A_STICK,

    // CPU 
    //OP_CPU_ID        = 2001, // CPU -> Scheduler: envía int id_cpu
    OP_DEVOLVER_PID = 2002, // SChdeuler -> CPU: cpu que le devuelva el PID a scheduler en caso de syscall/interrupcion
    OP_PEDIR_CONTEXTO = 2003, // CPU -> Kernel Memory: pide contexto
    OP_SYSCALL_MAS_CONTEXTO = 2004, // CPU -> Kernel Scheduler: en caso de syscall, CPU le manda pid, tipo de syscall con sus operandos y devuelve el contexto a Scheduler (antes: OP_SYSCALL_CPU y OP_DEVOLVER_CONTEXTO)
    OP_FETCH = 2005, // CPU -> Kernel Memory: pide siguiente instruccion
    OP_INTERRUPCION_MAS_CONTEXTO = 2006, 
    OP_LEER   = 2007,  // CPU -> Memory Stick: pide leer bytes
    OP_ESCRIBIR = 2008, // CPU -> Memory Stick: pide escribir bytes
    MOTIVO_SEG_FAULT,
    //Memory Stick
    OP_LEIDO = 3001, //Stick -> Memory || CPU: envía el tamaño y el contenido de lo que leyó
    OP_ESCRITO = 3002, //Stick -> Memory || CPU: confirma que se escribió

    //Swap
    //OP_SWAP_SIZES = 4001, //Swap -> Memory: envía su tamaño y el del bloque. OjO,idem stick
    OP_ESCRITO_SWAP = 4001, //Swap -> Memory: confima que la escritura fue exitosa
    OP_LEIDO_SWAP = 4002, //Swap -> Memory: devuelve el contenido leído
    OP_LEIDO_SWAP_SIN_SEGMENTOS = 4003, //Swap -> Memory: devuelve que se leyó, pero ese pid no tenía segs

    // Scheduler
    OP_ENVIAR_PID = 5001, // Scheduler -> CPU: envia el pid a cpu para que ejecute el proceso
    OP_BSOD = 5002, // Scheduler -> scheduler le envia a cpu que desaloje todas las cpus
    OP_FINALIZAR_PROCESO = 5003, // Scheduler -> Memory => scheduler le envia la notif a memory para que finalice el proceso
    OP_INTERRUPTION =  5004, // Scheduler -> Cpu => scheduler le envia la interrupcion a CPU (general)
    OP_ENVIAR_PROCESO_NUEVO = 5005, // Scheduler -> Memory: envia el pid y el path del archivo de instrucciones del proceso nuevo :D
    OP_INT_QUANTUM = 5006, // Scheduler -> CPU le enviamos que hay una interrupcion de quantum
    OP_INT_BSOD = 5007, // Scheduler -> CPU le enviamos que hay una interrupcion de BOSD (bluee screen)
    OP_INT_PREEMPTION = 5008, // Scheduler -> CPU: le enviamos que hay una interrupcion por proceso mas prioritario
    OP_SOLICITAR_ESCRITURA_STDIN = 5009, // scheduler -> memory le solicitamos los datos a memory para stdin
    OP_SOLICITAR_DATOS_STDOUT = 5010, // scheduler -> memory solicitamos datos stdout
    OP_DEVOLVER_CONTEXTO = 5011, // Scheduler -> Memory: le devolvemos el contexto que recibimos de cpu
    OP_SUSPENDER_PROCESO = 5012, // Scheduler -> Memory: le avisamos a memory que suspenda el proceso actual
    OP_SOLICITAR_DESUSPENSION = 5013, // Scheduler -> Memory: le solicitamos a memory que desuspenda el proceso <PID>.
                                       // Memory decide sola: si entra sin compactar, YA lo desuspende y responde
                                       // OP_RESPUESTA_ESPACIO_SUSPENDIDO con hay_espacio=1; si no entra, no lo
                                       // desuspende, dispara la compactación y responde con hay_espacio=0.
    OP_MEM_ALLOC = 5014, // Scheduler -> Memory: le avisamos a memory que realice una syscall de MEM_ALLOC
    OP_MEM_FREE = 5015, // Scheduler -> Memory: le avisamos a memory que realice una syscall de MEM_FREE
    OP_CPU_DESALOJADAS = 5016, //Scheduler -> Memory: avisa que todas las cpus fueron desalojadas
    OP_FINALIZAR_TODOS_LOS_PROCESOS =  5017,
    OP_INT_COMPACTACION = 5018, // Scheduler -> CPU: interrupcion para desalojar por compactacion de memoria
    OP_CONSULTAR_ESPACIO_SUSPENDIDO = 5019, // (sin uso actualmente) Se reemplazó por OP_SOLICITAR_DESUSPENSION,
                                             // que ahora resuelve consulta + desuspensión en un solo pedido/respuesta

    // IO
    OP_ID_IO = 6001, // IO -> Scheduler: envía tipo + id de IO

    // Memory
    OP_ENVIAR_CONTEXTO = 7001, // Memory -> CPU: envía contexto de ejecucion (same para CPU -> Memory)
    OP_ENVIAR_INSTRUCCION = 7002, // Memory -> CPU: envía siguiente intrucción
    OP_ATENDER_CORRUPCION = 7003, // Memory -> Scheduler => memory le envia a scheduler de atender corrupcion de memoria
    OP_DATOS_STDOUT = 7004, // Memory -> Scheduler: solicita los datos para una syscall de STDOUT (bry no lo cambies AHRE deja mi expresividad en paz)
    OP_ESCRITURA_STDIN = 7005, // Memory -> scheduler nos envia los datos de STDIN a scheduler
    OP_CONTEXTO_ACTUALIZADO = 7006, //Memory -> Scheduler: memory le avisa a scheduler que el contexto fue actualizado de modo que KS pueda seguir
    OP_CONTEXTO_CREADO = 7007, //Memory -> Scheduler: memory le avisa a scheduler que el contexto para un nuevo proceso fue creado de modo que KS pueda seguir
    OP_MEM_ALLOC_OK = 7008, // Memory -> Scheduler: le avisa a scheduler que la syscall de MEM_ALLOC se realizo con exito
    OP_MEM_ALLOC_FAIL = 7009, // Memory -> Scheduler: le avisa a scheduler que la syscall de MEM_ALLOC fallo por falta de memoria
    OP_MEM_FREE_OK = 7010, // Memory -> Scheduler: le avisa a scheduler que la syscall de MEM_FREE se realizo con exito
    OP_MEM_FREE_FAIL = 7011, // Memory -> Scheduler: le avisa a scheduler que la syscall de MEM_FREE fallo porque el proceso no tenia ese bloque asignado o no existe
    OP_TAMANIO_MEMORIA_ACTUALIZADO = 7012,// Memory -> Scheduler: le avisa a scheduler que el tamaño de la memoria se actualizo por la conexion de un nuevo Memory Stick
    OP_HAY_COMPACTACION = 7013,//Memory -> Scheduler: avisa que hay que compactar, así desaloja todas las cpus..
    OP_LEER_STICK = 7014, // Memory -> Stick: le avisa a stick que tiene que leer
    OP_ESCRIBIR_STICK = 7015, // Memory -> Stick: le avisa a stick que tiene que escribir
    OP_COMPACTACION_FINALIZADA = 7016, // Memory -> Scheduler: le avisa a scheduler que la compactación finalizó para que pueda seguir con los procesos
    OP_PROCESO_LIBERADO = 7017, // Memory -> Scheduler: le avisa a scheduler que el proceso fue liberado por finalización de proceso o por suspensión de proceso
    OP_ESCRIBIR_SWAP = 7018, // Memory -> Swap: le avisa a swap que tiene que escribir
    OP_LEER_SWAP = 7019, // Memory -> Swap: le avisa a swap que tiene que leer
    OP_RESPUESTA_ESPACIO_SUSPENDIDO = 7020, // Memory -> Scheduler: responde a OP_SOLICITAR_DESUSPENSION con <PID><int hay_espacio (0/1)>.
                                             // hay_espacio=1: el proceso YA fue desuspendido por Memory.
                                             // hay_espacio=0: no se desuspendió (Memory disparó una compactación)
};

#endif