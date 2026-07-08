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

t_log* logger = NULL; 
pthread_mutex_t mutex_logger = PTHREAD_MUTEX_INITIALIZER;

// Devuelve en string el motivo de interrupcion recibido
static const char* nombre_motivo_interrupcion(uint32_t motivo) {
    switch (motivo) {
        case OP_INT_QUANTUM:
            return "OP_INT_QUANTUM";
        case OP_INT_BSOD:
            return "OP_INT_BSOD";
        case OP_INT_PREEMPTION:
            return "OP_INT_PREEMPTION";
        case OP_INT_COMPACTACION:
            return "OP_INT_COMPACTACION";
        default: 
            return "MOTIVO_DESCONOCIDO";
    }
}

static void uso(const char* prog){
    fprintf(stderr, "Uso: %s <cpu.config> <identificador>\n", prog);
}

// variables globales necesarias para que los hilos accedan a ip puerto e id
static char* ip_scheduler;
static char* puerto_scheduler;
static char* ip_memory;
static char* puerto_memory;
// ya no se usan ip y puerto fijos de memorystick, los manda Kernel Memory en tiempo de ejecución
static uint32_t id_cpu;
static int socket_memory;

static int correr = 1;

pthread_mutex_t mutex_correr = PTHREAD_MUTEX_INITIALIZER;

// para compartir contexto entre atender_memory y pedir_contexto
sem_t sem_contexto_listo;
t_contexto_ejecucion* contexto_compartido = NULL;

// para compartir instruccion entre atender_memory y fetch
sem_t sem_instruccion_lista;
char* instruccion_compartida = NULL;

volatile uint32_t motivo_interrupcion = 0;
volatile uint32_t pid_ejecutando = 0;
pthread_mutex_t mutex_interrupcion = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t mutex_instruccion  = PTHREAD_MUTEX_INITIALIZER; 
pthread_mutex_t mutex_contexto = PTHREAD_MUTEX_INITIALIZER;

sem_t sem_hayReady_cmn;
int cantidad_colas_cmn = 0;


static int seguir_corriendo() {
    pthread_mutex_lock(&mutex_correr);
    int val = correr;
    pthread_mutex_unlock(&mutex_correr);
    return val;
}

// Función para enviar handshake + id
void enviar_handshake_id_cpu(int socket, uint32_t id_cpu, int code_hello){ 
    t_paquete* p = crear_paquete();
    p->codigo_operacion =  code_hello;
    agregar_a_paquete(p, &id_cpu, sizeof(uint32_t));
    enviar_paquete(p, socket);
    eliminar_paquete(p);
}

// Función Scheduler manda el PID 
int recibir_pid(int socket_scheduler_peticiones) {
    t_list* campos = recibir_paquete(socket_scheduler_peticiones);
    uint32_t pid = *(uint32_t*) list_get(campos, 0);
    loggear_info(logger, &mutex_logger, "PID: %u - Recibido desde Kernel Scheduler", pid);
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

    pthread_mutex_lock(&mutex_contexto);
    t_contexto_ejecucion* contexto = contexto_compartido;
    contexto_compartido = NULL;
    pthread_mutex_unlock(&mutex_contexto);

    loggear_info(logger, &mutex_logger, "PID: %u - Contexto recibido (PC=%u)", pid, contexto->registros->PC); // PC inicial
    return contexto;
// se debe eliminar_contexto(contexto); luego de usarla
}

static void liberar_stick(void* ptr) {
    t_stick* s = (t_stick*) ptr;
    // Al devolver el contexto -> la CPU se desconecta del Memory Stick
    // en la proxima vez que reciba un contexto, se reconectara a los sticks de la lista que le llegue
    if (s->socket > 0) {
        shutdown(s->socket, SHUT_RDWR);
        close(s->socket);
        loggear_info(logger, &mutex_logger, "## Desconectado Memory Stick: (ip:%s, puerto:%s)(sock=%d)", s->ip, s->puerto, s->socket);
    }
    free(s->ip);
    free(s->puerto);
    free(s);
}

void eliminar_contexto(t_contexto_ejecucion* unContexto) {
    free(unContexto->registros);
    list_destroy_and_destroy_elements(unContexto->tabla_segmentos, free);
    if (unContexto->tabla_sticks) {
        list_destroy_and_destroy_elements(unContexto->tabla_sticks, liberar_stick);
    }
    free(unContexto);
}


// funciones atender servidores --------------------------------------------------

// Agregar global para el socket de interrupciones
static int socket_scheduler_peticiones;
static int socket_scheduler_interrupciones;

// Separar en dos hilos/funciones:

void *atender_scheduler_peticiones(void *arg) {
    int socket_scheduler_peticiones = (intptr_t) arg;
    while (1) {
        int cod_op = recibir_operacion(socket_scheduler_peticiones);
        if (cod_op <= 0) {
            loggear_error(logger, &mutex_logger, "Conexión cerrada por Kernel Scheduler(peticiones), sock=%d",socket_scheduler_peticiones);
            pthread_mutex_lock(&mutex_correr);
            correr = 0;
            pthread_mutex_unlock(&mutex_correr);
            exit(EXIT_FAILURE);
        }
        switch (cod_op) {
            case OP_ENVIAR_PID: {
                loggear_info(logger, &mutex_logger, "[CPU-PETICIONES] Codigo de operacion recibido: OP_ENVIAR_PID");

                uint32_t pid = recibir_pid(socket_scheduler_peticiones);
                pthread_mutex_lock(&mutex_interrupcion);
                pid_ejecutando = pid;
                motivo_interrupcion = 0;
                pthread_mutex_unlock(&mutex_interrupcion);

                t_contexto_ejecucion* contexto = pedir_contexto(socket_memory, pid);
                if (contexto == NULL) break;
                ciclo_instruccion(pid, contexto, socket_memory, socket_scheduler_peticiones);
                eliminar_contexto(contexto);
                break;
            }
        }
    }
    return NULL;
}

void *atender_scheduler_interrupciones(void *arg) {
    int socket_scheduler_interrupciones = (intptr_t) arg;
    loggear_info(logger, &mutex_logger, "[CPU-INTERRUPCIONES] hilo arrancado, escuchando sock=%d", socket_scheduler_interrupciones);
    while (1) {
        loggear_info(logger, &mutex_logger, "[CPU-INTERRUPCIONES] esperando operacion...");
        int cod_op = recibir_operacion(socket_scheduler_interrupciones);
        loggear_info(logger, &mutex_logger, "[CPU-INTERRUPCIONES] recibi op=%d", cod_op);
        if (cod_op <= 0) {
            loggear_error(logger, &mutex_logger, "Conexión cerrada por Kernel Scheduler(interrupciones), sock=%d",socket_scheduler_interrupciones);
            pthread_mutex_lock(&mutex_correr);
            correr = 0;
            pthread_mutex_unlock(&mutex_correr);
            exit(EXIT_FAILURE);
        }
        switch (cod_op) {
            case OP_INTERRUPTION: {
                loggear_info(logger, &mutex_logger, "[CPU-INTERRUPCIONES] Codigo de operacion recibido: OP_INTERRUPTION");

                t_list* valores = recibir_paquete(socket_scheduler_interrupciones);
                uint32_t motivo = *(uint32_t*) list_get(valores, 0);
                uint32_t pid = *(uint32_t*) list_get(valores, 1);
                list_destroy_and_destroy_elements(valores, free);
                
                loggear_info(logger, &mutex_logger, "[CPU-INTERRUPCIONES] Motivo recibido: %s (PID objetivo: %u)", nombre_motivo_interrupcion(motivo), pid);

                pthread_mutex_lock(&mutex_interrupcion);
                uint32_t pid_actual = pid_ejecutando; 
                if (motivo == OP_INT_BSOD) {
                    // BSOD interrumpe sin importar qué PID está corriendo
                    motivo_interrupcion = motivo;
                    pthread_mutex_unlock(&mutex_interrupcion);
                    loggear_info(logger, &mutex_logger, "## BSOD recibido - interrumpiendo CPU");
 
                    if (pid_actual == 0) {
                        t_paquete* p = crear_paquete();
                        p->codigo_operacion = OP_INTERRUPTION;
                        uint32_t motivo_bsod = OP_INT_BSOD;
                        uint32_t pid_idle    = 0;
                        agregar_a_paquete(p, &motivo_bsod, sizeof(uint32_t));
                        agregar_a_paquete(p, &pid_idle,    sizeof(uint32_t));
                        enviar_paquete(p, socket_scheduler_interrupciones);
                        eliminar_paquete(p);
                    }
                } else if (pid == pid_actual) {
                    motivo_interrupcion = motivo;
                    pthread_mutex_unlock(&mutex_interrupcion);
                    loggear_info(logger, &mutex_logger, "## Interrupción recibida - Motivo: %u - PID: %u", motivo, pid);
                } else {
                    pthread_mutex_unlock(&mutex_interrupcion);
                    loggear_warning(logger, &mutex_logger, "Interrupción ignorada: PID %u no coincide con el proceso actual %u", pid, pid_actual);
                }
                break;
            }
            default:
                loggear_warning(logger, &mutex_logger, "Op desconocida en interrupciones: %d, sock=%d", cod_op,socket_scheduler_interrupciones);
                break;
        }
    }
    return NULL;
}

void *atender_memorystick(void *arg)
{
    int socket_memorystick = (intptr_t) arg;
 
    // atender mensajes del Memory Stick
    while(1){
        int cod_op=recibir_operacion(socket_memorystick); 
        if (cod_op <= 0) {
            loggear_error(logger, &mutex_logger, "Conexión cerrada por Memory Stick");
            liberar_conexion(socket_memorystick);
            break;
        }

        switch (cod_op) {
            //cases para operaciones 
            
            default:
                loggear_warning(logger, &mutex_logger, "Operación desconocida: %d, en atender Memory Stick", cod_op);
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
    while(1) {
        loggear_info(logger, &mutex_logger, "DEBUG atender_memory: esperando operacion..."); 
        int cod_op = recibir_operacion(socket_memory);
        loggear_info(logger, &mutex_logger, "DEBUG atender_memory: recibi op=%d", cod_op);

        if (cod_op <= 0) {
            loggear_error(logger, &mutex_logger, "Conexión cerrada por Kernel Memory");
            liberar_conexion(socket_memory);
            pthread_mutex_lock(&mutex_correr);
            correr = 0;
            pthread_mutex_unlock(&mutex_correr);
            break;
        }

        switch (cod_op) {
            //cases para operaciones 
            /*case OP_CONECTATE_A_STICK: { // Kernel Memory le manda a cpu la ip y puerto del memory stick al que debe conectarse
                // cada CPU puede conectarse al memory stick que Kernel Memory le indique
                t_list* campos = recibir_paquete(socket_memory);
                if (!campos || list_size(campos) < 2) {
                    loggear_error(logger, &mutex_logger, "OP_CONECTATE_A_STICK: no se recibió ip/puerto del stick");
                    if (campos) list_destroy_and_destroy_elements(campos, free);
                    break;
                }
                char* ip_stick = strdup((char*) list_get(campos, 0));
                char* puerto_stick = strdup((char*) list_get(campos, 1));
                list_destroy_and_destroy_elements(campos, free);

                // Conexion con Memory Stick
                int socket_memorystick = crear_conexion(ip_stick, puerto_stick);

                if(socket_memorystick < 0){
                    loggear_error(logger, &mutex_logger, "No pude conectar a Memory Stick %s:%s", ip_stick, puerto_stick);
                    free(ip_stick);
                    free(puerto_stick);
                    break;
                }
                loggear_info(logger, &mutex_logger, "Conectado a Memory Stick %s:%s", ip_stick, puerto_stick);

                // Handshake Memory Stick
                enviar_handshake_id_cpu(socket_memorystick, id_cpu, OP_HELLO_CPU);
                loggear_info(logger, &mutex_logger, "Handshake con Memory Stick en %s enviado (CPU_ID= %u)", puerto_stick, id_cpu);

                free(ip_stick);
                free(puerto_stick);

                pthread_t hilo_memorystick;
                pthread_create(&hilo_memorystick, NULL, atender_memorystick, (void*)(intptr_t)socket_memorystick); // esto deberia pasar segun los sticks que entran y salen
                //por ahora, solo intenta conectarse a un stick cada vez que memory le dice que se conecte
                pthread_detach(hilo_memorystick);
                
                break;
            }*/
            case OP_ENVIAR_CONTEXTO: { // recibir respuesta del Kernel Memory luego de pedir_contexto
                loggear_info(logger, &mutex_logger, "[CPU-MEMORY] Codigo de operacion recibido: OP_ENVIAR_CONTEXTO");

                t_list* campos = recibir_paquete(socket_memory);
                if (!campos || list_size(campos) < 4) {
                    loggear_error(logger, &mutex_logger, "Paquete OP_ENVIAR_CONTEXTO invalido");
                    if (campos) list_destroy_and_destroy_elements(campos, free);
                    break;
                }
                // reserva memoria para la estructura principal, contexto
                t_contexto_ejecucion* contexto = malloc(sizeof(t_contexto_ejecucion));
                // reserva memoria para registros
                contexto->registros = malloc(sizeof(t_registros));
                contexto->tabla_segmentos = list_create(); // crea uns lista para guardar segmentos
                // deserializar: pid
                contexto->pid = *(uint32_t*) list_get(campos, 0);
                // registros
                memcpy(contexto->registros, list_get(campos, 1), sizeof(t_registros));
                // cantidad de segmentos
                int cant_segmentos = *(int*) list_get(campos, 2);

                if (list_size(campos) < (size_t)(5 + cant_segmentos)) { // chequea que realmente llegaran la cant de elementos esperados, 3 fijos(pid, registros, cant seg) + n segmentos
                    loggear_error(logger, &mutex_logger, "cant_segmentos inválido: %d", cant_segmentos);
                    // si loguea error: libera memoria: registros, destruye lista y libera estructura principal contexto
                    free(contexto->registros);
                    list_destroy(contexto->tabla_segmentos);
                    free(contexto);
                    list_destroy_and_destroy_elements(campos, free); // libera paquete recibido
                    break;
                }
                // deserializar segmentos
                for (int i = 0; i < cant_segmentos; i++) {
                    t_segmento* seg = malloc(sizeof(t_segmento)); // reserva memoria para un segmento
                    memcpy(seg, list_get(campos, 3 + i), sizeof(t_segmento)); // copia desde el paquete al struct
                    list_add(contexto->tabla_segmentos, seg);
                }

                //tamaño maximo segmento
                contexto->tam_max_segmento = *(int*) list_get(campos, 3 + cant_segmentos);
                loggear_info(logger, &mutex_logger, "apenas de deserializar sticks, %d,%d,%d",list_size(campos),cant_segmentos,contexto->tam_max_segmento);

                // cantidad de sticks                
                int cant_sticks = *(int*) list_get(campos, 4 + cant_segmentos);
                loggear_info(logger, &mutex_logger, "cant sticks %d", cant_sticks);
                //lista de sticks
                contexto->tabla_sticks = list_create();
                for (int i = 0; i < cant_sticks; i++) {
                    t_stick* stick = malloc(sizeof(t_stick));
                    int base = 5 + cant_segmentos + (i * 3);
                    stick->size   = *(uint32_t*) list_get(campos, base);
                    stick->ip     = strdup((char*) list_get(campos, base + 1));
                    stick->puerto = strdup((char*) list_get(campos, base + 2));

                    // Conexion con Memory Stick indicado en el contexto
                    stick->socket = crear_conexion(stick->ip, stick->puerto);

                    if (stick->socket < 0) {
                        loggear_error(logger, &mutex_logger, "No pude conectar a Memory Stick (ip:%s,puerto:%s)", stick->ip, stick->puerto);
                    
                    } else {
                        loggear_info(logger, &mutex_logger, "Conectado a Memory Stick %s:%s", stick->ip, stick->puerto);

                        // Handshake Memory Stick
                        enviar_handshake_id_cpu(stick->socket, id_cpu, OP_HELLO_CPU);
                        loggear_info(logger, &mutex_logger, "Handshake con Memory Stick en %s enviado (CPU_ID= %u)", stick->puerto, id_cpu);
                    }

                    list_add(contexto->tabla_sticks, stick);
                }

                list_destroy_and_destroy_elements(campos, free); // una vez deserializado todo, ya no se necesita el paquete

                pthread_mutex_lock(&mutex_contexto);
                contexto_compartido = contexto;
                pthread_mutex_unlock(&mutex_contexto);
                sem_post(&sem_contexto_listo); // avisa a pedir_contexto que ya tiene el contexto
                break;
            }
            case OP_ENVIAR_INSTRUCCION: { // recibir instrucción pedida en fetch
                loggear_info(logger, &mutex_logger, "[CPU-MEMORY] Codigo de operacion recibido: OP_ENVIAR_INSTRUCCION");

                t_list* valores = recibir_paquete(socket_memory);
                pthread_mutex_lock(&mutex_instruccion);
                instruccion_compartida = strdup((char*) list_get(valores, 0)); // se hace una copia del string para no depender de la memoria del paquete
                pthread_mutex_unlock(&mutex_instruccion);
                list_destroy_and_destroy_elements(valores, free);

                sem_post(&sem_instruccion_lista); // avisa a fetch que ya tiene la instruccion
                break;
            }

            default:
                loggear_warning(logger, &mutex_logger, "Operación desconocida: %d, en atender Kernel Memory", cod_op);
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

    ip_scheduler       = config_get_string_value(cfg, "IP_SCHEDULER");
    puerto_scheduler   = config_get_string_value(cfg, "PUERTO_SCHEDULER");
    ip_memory          = config_get_string_value(cfg, "IP_MEMORY");
    puerto_memory      = config_get_string_value(cfg, "PUERTO_MEMORY");
    // se eliminan ip_memorystick y puerto_memorystick del config;
    // ahora los manda Kernel Memory dinamicamente por OP_CONECTATE_A_STICK

    char nombre_log[50];
    sprintf(nombre_log, "cpu_%s.log", identificador); // ej archivo: cpu_33.log

    char nombre_logger[50];
    sprintf(nombre_logger, "CPU_%s", identificador); // ej etiqueta: [CPU_33]

    logger = log_create(nombre_log, nombre_logger, true, LOG_LEVEL_DEBUG);

    id_cpu = (uint32_t) atoi(identificador);

    // inicializar semaforos antes de lanzar los hilos
    sem_init(&sem_contexto_listo, 0, 0);
    sem_init(&sem_instruccion_lista, 0, 0);

    pthread_t hilo_memory;

    // Conexion con Kernel Scheduler --------------------------------
    pthread_t hilo_scheduler_peticiones, hilo_scheduler_interrupciones;

    socket_scheduler_peticiones = crear_conexion(ip_scheduler, puerto_scheduler);
    // Handshake identificando que es el canal de peticiones
    enviar_handshake_id_cpu(socket_scheduler_peticiones, id_cpu, OP_HELLO_CPU_PETICIONES); 
    loggear_info(logger, &mutex_logger, "Che me conecté con Kernel Scheduler (peticiones)");

    // Socket de INTERRUPCIONES (solo recibe OP_INTERRUPTION)
    socket_scheduler_interrupciones = crear_conexion(ip_scheduler, puerto_scheduler);
    enviar_handshake_id_cpu(socket_scheduler_interrupciones, id_cpu, OP_HELLO_CPU_INTERRUPCIONES); 
    loggear_info(logger, &mutex_logger, "Che me conecté con Kernel Scheduler (interrupciones)");

    

    // Conexion con Kernel Memory ------------------------------------
    socket_memory = crear_conexion(ip_memory, puerto_memory);

    if(socket_memory < 0){
        loggear_error(logger, &mutex_logger, "No pude conectar a Kernel Memory %s:%s", ip_memory, puerto_memory);
        return EXIT_FAILURE;
    }
    loggear_info(logger, &mutex_logger, "Conectado a Kernel Memory, sock:%d",socket_memory);

    // Handshake Kernel Memory: tambien le envia su identificador
    enviar_handshake_id_cpu(socket_memory, id_cpu,OP_HELLO_CPU);
    loggear_info(logger, &mutex_logger, "Handshake con Kernel Memory enviado (CPU_ID= %u)", id_cpu);

    pthread_create(&hilo_memory, NULL, atender_memory, (void*)(intptr_t)socket_memory);
    
    pthread_create(&hilo_scheduler_peticiones, NULL, atender_scheduler_peticiones,
                (void*)(intptr_t)socket_scheduler_peticiones);
    pthread_create(&hilo_scheduler_interrupciones, NULL, atender_scheduler_interrupciones,
                (void*)(intptr_t)socket_scheduler_interrupciones);
    pthread_detach(hilo_memory);    
    pthread_detach(hilo_scheduler_interrupciones);
    pthread_detach(hilo_scheduler_peticiones);

    while(seguir_corriendo())
    {

    }

    // destruir semaforos al cerrar
    sem_destroy(&sem_contexto_listo);
    sem_destroy(&sem_instruccion_lista);

    config_destroy(cfg);
    pthread_mutex_lock(&mutex_logger);
    log_destroy(logger);
    pthread_mutex_unlock(&mutex_logger);
    return EXIT_SUCCESS;
}