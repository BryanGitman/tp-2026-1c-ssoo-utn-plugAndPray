#ifndef KERNEL_MEMORY_ESTRUCTURAS_H_
#define KERNEL_MEMORY_ESTRUCTURAS_H_

//estructuras
typedef struct {
    int socket;
}t_scheduler;

typedef struct{
    int socket;       
    uint32_t id;       
}t_cpu;

typedef struct{
    int socket;       
    uint32_t size;       
}t_stick;

typedef struct {
    int socket;
    //uint32_t size; 
    //uint32_t size_block; 
}t_swap;

#endif //KERNEL_MEMORY_ESTRUCTURAS_H_