#include <utils/hello.h>
#include <utils/protocolo.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <commons/log.h>
#include <commons/config.h>


static void uso(const char* prog){
    fprintf(stderr, "Uso: %s <cpu.config> <identificador>\n", prog);
}

int main(int argc, char** argv) {
    if(argc < 3){ uso(argv[0]); return 1; }

    const char* ruta_cfg   = argv[1]; // archivo de configuración
    const char* path_proceso0 = argv[2]; // identificador

//creamos el config
    t_config* cfg = config_create((char*)ruta_cfg);
    if(!cfg){ fprintf(stderr, "No pude abrir %s\n", ruta_cfg); return 1; }

    char* ip_scheduler       = config_get_string_value(cfg, "IP_SCHEDULE");
    char* puerto_scheduler   = config_get_string_value(cfg, "PUERTO_SCHEDULE");
    char* ip_memory          = config_get_string_value(cfg, "IP_MEMORY");
    char* puerto_memory      = config_get_string_value(cfg, "PUERTO_MEMORY");
    char* ip_memorystick     = config_get_string_value(cfg, "IP_MEMORY_STICK");
    char* puerto_memorystick = config_get_string_value(cfg, "PUERTO_MEORY_STICK");

    logger = log_create("cpu.log", "CPU", true, LOG_LEVEL_DEBUG);

// Conexion con Kernel SCheduler
    int socket_scheduler = crear_conexion(ip_scheduler, puerto_scheduler);

    if(socket_scheduler < 0){
        log_error(logger, "No pude conectar a Kernel Scheduler %s:%s", ip_scheduler, puerto_scheduler);
        config_destroy(cfg); 
        log_destroy(logger); 
        return 1;
    }
    log_info(logger, "Conectado a Kernel Scheduler");

// Handshake Kernel Schedule: identificarse como cpu y enviar identificador
    int op_hello_cpu = OP_HELLO_CPU;
    send(socket_scheduler, &op_hello_cpu, sizeof(op_hello_cpu), 0);
 
    int op_id_cpu = OP_CPU_ID;
    send(socket_scheduler, &op_id_cpu, sizeof(op_id_cpu), 0);

    uint32_t id_cpu = (uint32_t) atoi(identificador);
    send(socket_scheduler, &id_cpu, sizeof(id_cpu), 0);

    log_info(logger, "Handshake con Kernel Scheduler enviado (CPU_ID=%s)", identificador);

// Conexion con Kernel Memory
    int socket_memory = crear_conexion(ip_memory, puerto_memory);

    if(socket_memory < 0){
        log_error(logger, "No pude conectar a Kernel Memory %s:%s", ip_memory, puerto_memory);
        config_destroy(cfg); 
        log_destroy(logger); 
        return 1;
    }
    log_info(logger, "Conectado a Kernel Memory");

// Handshake Kernel Memory
    int op_hello_memory = OP_HELLO_CPU;
    send(socket_memory, &op_hello_memory, sizeof(op_hello_memory), 0);

// Conexion con Memory Stick
    int socket_memorystick = crear_conexion(ip_memorystick, puerto_memorystick);

    if(socket_memorystick < 0){
        log_error(logger, "No pude conectar a Memory Stick %s:%s", ip_memorystick, puerto_memorystick);
        config_destroy(cfg); 
        log_destroy(logger); 
        return 1;
    }
    log_info(logger, "Conectado a Memory Stick");

// Handshake Memory Stick
    int op_hello_memorystick = OP_HELLO_CPU;
    send(socket_memorystick, &op_hello_memorystick, sizeof(op_hello_memorystick), 0);


// Loop principal
    while(1){

        
    }
 
    liberar_conexion(socket_scheduler);
    liberar_conexion(socket_memory);
    liberar_conexion(socket_memorystick);
    config_destroy(cfg);
    log_destroy(logger);
    return 0;
}