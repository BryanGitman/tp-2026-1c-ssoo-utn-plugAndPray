#include <utils/hello.h> // recibir_operacion, recibir_buffer, recibir_paquete, crear_conexion, crear_paquete, agregar_a_paquete, enviar_paquete, eliminar_paquete, liberar_conexion
#include <utils/protocolo.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <commons/log.h>
#include <commons/config.h>
#include <pthread.h>
#include <unistd.h>
#include <semaphore.h>

#include <utils/estructuras.h> // t_registros
#include <cpu_ciclo_instruccion.h> // fetch, destruir_instruccion, decode, syscall_avisar_scheduler, es_syscall,(funcion para ejecutar cada instruccion) , ejecutar_instruccion, execute 


static void uso(const char* prog){
    fprintf(stderr, "Uso: %s <cpu.config> <identificador>\n", prog);
}

// variables globales necesarias para que los hilos accedan a ip puerto e id
static char* ip_scheduler;
static char* puerto_scheduler;
static char* ip_memory;
static char* puerto_memory;
static char* ip_memorystick; // borrar linea, si kernel memory me dice a que memory stick conectarme
static char* puerto_memorystick; // borrar linea, si kernel memory me dice a que memory stick conectarme
static uint32_t id_cpu;
static int socket_memory;
volatile uint32_t motivo_interrupcion = 0;

static int correr = 1;

// para compartir contexto entre atender_memory y pedir_contexto
sem_t sem_contexto_listo;
t_contexto_ejecucion* contexto_compartido = NULL;

// para compartir instruccion entre atender_memory y fetch
sem_t sem_instruccion_lista;
char* instruccion_compartida = NULL;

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
    // espera que atender_memory deserialice el contexto y haga sem_post
    sem_wait(&sem_contexto_listo);

    t_contexto_ejecucion* contexto = contexto_compartido;
    contexto_compartido = NULL;

    log_info(logger, "PID: %u - Contexto recibido (PC=%u)", pid, contexto->registros->PC); // PC inicial
    return contexto;
// se debe eliminar_contexto(contexto); luego de usarla
}

void eliminar_contexto(t_contexto_ejecucion* unContexto) {
    free(unContexto->registros);
    list_destroy_and_destroy_elements(unContexto->tabla_segmentos, free);
    free(unContexto);
}


// funciones atender servidores --------------------------------------------------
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
    //cases para operaciones 
        switch (cod_op) {
            case OP_ENVIAR_PID: {
                uint32_t pid = recibir_pid(socket_scheduler);
                
                t_contexto_ejecucion* contexto = pedir_contexto(socket_memory, pid);
                if(contexto == NULL) 
                    break;
                    
                ciclo_instruccion(pid, contexto, socket_memory, socket_scheduler);

                eliminar_contexto(contexto);
                break;  


            }
            case OP_INTERRUPTION:{ 
                t_list* valores = recibir_paquete(socket_scheduler);
                uint32_t motivo = *(uint32_t*) list_get(valores, 0); // recibo motivo de interrupcion
                list_destroy_and_destroy_elements(valores, free);

                motivo_interrupcion = motivo; // OP_INT_BSOD o otro

                log_info(logger, "##Interrupción recibida desde Kernel Scheduler - Motivo: %u", motivo_interrupcion);
                break;
            }
            
            default:
                log_warning(logger, "Operación desconocida: %d, en atender Kernel Scheduler", cod_op);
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
                log_warning(logger, "Operación desconocida: %d, en atender Memory Stick", cod_op);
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
            case OP_CONECTATE_A_STICK: { // aca kernel memory deberia mandar la ip y puerto del stick al que quiere que se conecte cpu?
                /*
                 // Recibir ip y puerto del stick desde kernel_memory
                t_list* datos = recibir_paquete(socket_memory);
                char* ip_memorystick    = (char*) list_get(datos, 0); // ip
                char* puerto_memorystick = (char*) list_get(datos, 1); // puerto
                */
                // Conexion con Memory Stick
                int socket_memorystick = crear_conexion(ip_memorystick, puerto_memorystick);

                if(socket_memorystick < 0){
                    log_error(logger, "No pude conectar a Memory Stick %s:%s", ip_memorystick, puerto_memorystick);
                    return NULL; //EXIT_FAILURE;
                }
                log_info(logger, "Conectado a Memory Stick");

                // Handshake Memory Stick
                enviar_handshake_id_cpu(socket_memorystick, id_cpu);
                log_info(logger, "Handshake con Memory Stick en %s enviado (CPU_ID= %u)", puerto_memorystick, id_cpu);

                pthread_t hilo_memorystick;

                pthread_create(&hilo_memorystick, NULL, atender_memorystick, (void*)(intptr_t)socket_memorystick); // esto deberia pasar segun los sticks que entran y salen
                //por ahora, solo intenta conectarse a un stick cada vez que memory le dice que se conecte
                pthread_detach(hilo_memorystick);
                /*
                list_destroy_and_destroy_elements(datos, free);
                */
                break;
            }
            case OP_ENVIAR_CONTEXTO: { // recibir respuesta del Kernel Memory luego de pedir_contexto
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

                contexto_compartido = contexto;
                sem_post(&sem_contexto_listo); // avisa a pedir_contexto que ya tiene el contexto
                break;
            }
            case OP_ENVIAR_INSTRUCCION: { // recibir instrucción pedida en fetch
                t_list* valores = recibir_paquete(socket_memory);
                instruccion_compartida = strdup((char*) list_get(valores, 0)); // se hace una copia del string para no depender de la memoria del paquete
                list_destroy_and_destroy_elements(valores, free);

                sem_post(&sem_instruccion_lista); // avisa a fetch que ya tiene la instruccion
                break;
            }

            default:
                log_warning(logger, "Operación desconocida: %d, en atender Kernel Memory", cod_op);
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
    ip_memorystick     = config_get_string_value(cfg, "IP_MEMORY_STICK"); // borrar linea, si kernel memory me dice a que memory stick conectarme
    puerto_memorystick = config_get_string_value(cfg, "PUERTO_MEMORY_STICK"); // borrar linea, si kernel memory me dice a que memory stick conectarme

    //logger = log_create("cpu.log", "CPU", true, LOG_LEVEL_DEBUG); ---antes
    char nombre_log[50];
    sprintf(nombre_log, "cpu_%s.log", identificador); // ej archivo: cpu_33.log
    char nombre_logger[50];
    sprintf(nombre_logger, "CPU_%s", identificador); // ej etiqueta: [CPU_33]

    logger = log_create(nombre_log, nombre_logger, true, LOG_LEVEL_DEBUG);

    id_cpu = (uint32_t) atoi(identificador);

    // inicializar semaforos antes de lanzar los hilos
    sem_init(&sem_contexto_listo, 0, 0);
    sem_init(&sem_instruccion_lista, 0, 0);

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
    socket_memory = crear_conexion(ip_memory, puerto_memory);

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

    // destruir semaforos al cerrar
    sem_destroy(&sem_contexto_listo);
    sem_destroy(&sem_instruccion_lista);

    config_destroy(cfg);
    log_destroy(logger);
    return EXIT_SUCCESS;
}