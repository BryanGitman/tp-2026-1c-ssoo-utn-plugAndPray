#ifndef CPU_CICLO_INSTRUCCION_H
#define CPU_CICLO_INSTRUCCION_H
#include <semaphore.h>
#include <stdint.h>
#include <stdbool.h>
#include <commons/log.h>
#include <utils/hello.h>
#include <utils/protocolo.h>

#include <utils/estructuras.h>
#include <mmu.h>

extern t_log* logger; 
extern pthread_mutex_t mutex_logger;

extern sem_t sem_instruccion_lista;
extern char* instruccion_compartida;

extern volatile uint32_t motivo_interrupcion;
extern volatile uint32_t pid_ejecutando;
extern pthread_mutex_t mutex_interrupcion;
extern pthread_mutex_t mutex_instruccion;
extern pthread_mutex_t mutex_contexto;
typedef struct {
    tipo_instruccion tipo;
    char* operando1;
    char* operando2;
} t_instruccion_decodificada;

// FETCH
char* fetch(int socket_memory, uint32_t pid, uint32_t pc);

// DECODE
t_instruccion_decodificada decode(char* instruccion_string);
void destruir_instruccion(t_instruccion_decodificada* instr);

// EXECUTE
bool es_syscall(tipo_instruccion tipo);

void syscall_avisar_scheduler_y_devolver_contexto(uint32_t pid, t_instruccion_decodificada instr, t_contexto_ejecucion* contexto, int socket_scheduler_peticiones);

// funciones 
uint32_t leer_registro(char* nombre, t_registros* registros);
void escribir_registro(char* nombre, uint32_t valor, t_registros* registros);

void ejecutar_noop();
void ejecutar_set(char* operando1, char* operando2, t_registros* registros, uint32_t pid);
void ejecutar_mov_in(char* operando1, t_contexto_ejecucion* contexto, t_list* sockets_sticks, int socket_scheduler_peticiones);
void ejecutar_mov_out(char* operando1, t_contexto_ejecucion* contexto, t_list* sockets_sticks, int socket_scheduler_peticiones);
void ejecutar_sum(char* operando1, char* operando2, t_registros* registros, uint32_t pid);
void ejecutar_sub(char* operando1, char* operando2, t_registros* registros, uint32_t pid);
void ejecutar_jnz(char* operando1, char* operando2, t_registros* registros, uint32_t pid);
void ejecutar_copy_mem(char* operando1, t_contexto_ejecucion* contexto, t_list* sockets_sticks, int socket_scheduler_peticiones);

void ejecutar_instruccion(t_instruccion_decodificada instr, t_contexto_ejecucion* contexto, int socket_scheduler_peticiones);

void interrupcion_avisar_scheduler_y_devolver_contexto(int socket_scheduler_peticiones, t_contexto_ejecucion* contexto, uint32_t motivo);

void ciclo_instruccion(uint32_t pid, t_contexto_ejecucion* contexto, int socket_memory, int socket_scheduler_peticiones);

#endif