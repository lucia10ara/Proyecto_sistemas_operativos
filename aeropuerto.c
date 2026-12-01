#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <semaphore.h>
#include <unistd.h>
#include <signal.h>
#include <sys/wait.h>
#include <stdbool.h>
#include <mqueue.h>
#include <string.h>
#include <sys/shm.h>
#include <sys/mman.h>
#include <err.h>
#include <errno.h>

#include <fcntl.h>
#include <sys/stat.h>


#define COLA "/mensajes" //cola de mensajes posix
#define SHM_MEMORIA "/memoria" //objeto de memoria compartida
#define MAX_MALETAS 10 //huecos de la cola (si se llena --> facturacion espera)
#define TAM_MENSAJE 128 //tamaño maximo de cada mensaje en bytes

//Señal que carga envia a facturacion cuando una maleta esta embarcada
//(usamos SIGUSR1 porque es una señal libre sin funcion fija)
#define SENAL_MALETA SIGUSR1 

/*Estructura compartida en los objetos compartidos de memoria*/
//asi carga le deja una nota a facturacion
struct shmbuf {
	pid_t pid_facturacion; //id del proceso facturacion
	int maleta_embarcada; // num de la ultima maleta embarcada
	char vuelo[16]; //vuelo de esa maleta
};

/*VARIABLES GLOBALES*/
pid_t pid_facturacion, pid_clasificacion; //pid de los 2 hijos (los guarda el padre)

mqd_t cola;   // por donde pasan las maletas --> 10 huecos
struct mq_attr attr; //atributos de la cola --> tamaño y max de mensajes
struct shmbuf *shmp;  //memoria compartida --> se apunta qué maleta se ha embarcado
int fd; //descriptor de la memoria compartida


//semaforos -> turnos para que los hilos vayan en orden: escaneo, clasificacion, carga
//sem_wait -> espero mi turno
//sem_post -> le paso el turno al siguiente
sem_t sem_escaneo; //turno de escaneo (empieza en 1 -> sem activo)
sem_t sem_clasificacion; //turno de clasificacion (empieza en 0 -> sem dormido)
sem_t sem_carga; //turno de carga (empieza en 0)


int tiempo_aleatorio(int min, int max) {
	return rand() % (max - min + 1) + min;
}

//3 HILOS --------------------------------------------
// Despues de la facturación (los semáforos les obliga a ir en orden)

//Hilo inicial: espera a que facturacion le pase la maleta, la escanea y avisa a clasificacion (siguiente hilo)
void* escaneo(void* arg) { //pasamos por parametro arg, que es el texto de la maleta que viene de facturacion (ej M1 -- VUELO01)

	printf("[HILO DE ESCANEO] Comienzo mi ejecución...\n");

	sem_wait(&sem_escaneo);  //espero mi turno

	//salgo del wait y hago el escaneo de la maleta
	printf("[HILO DE ESCANEO] Escaneando maleta %s...\n", (char *)arg);
	sleep(tiempo_aleatorio(1, 3)); // duerme el hilo entre 1 a 3 segundos simulando el escaneo de la maleta
	printf("[HILO DE ESCANEO] Maleta %s escaneada. Enviando a clasificación...\n", (char *)arg);

	sem_post(&sem_clasificacion); //aviso al hilo de clasificacion que ya puede empezar
	return NULL;  //null porque los hilos tienen que devolver algo
}

//Este hilo espera a que el escaneo acabe, clasifica la maleta y avisa al hilo de carga
void* clasificacion(void* arg) {
	printf("[HILO DE CLASIFICACIÓN] Comienzo mi ejecución...\n");

	sem_wait(&sem_clasificacion);       /* espero a que escaneo acabe */

	printf("[HILO DE CLASIFICACIÓN] Clasificando maleta %s...\n", (char *)arg);
	sleep(tiempo_aleatorio(2, 4));
	printf("[HILO DE CLASIFICACIÓN] Maleta %s clasificada. Enviando a carga...\n", (char *)arg);

	sem_post(&sem_carga);               /* turno para carga */
	return NULL;
}

//Este ultimo hilo espera a que la clasificación acabe, carga la maleta en el avion y avisa a facturación de que la maleta ha sido embarcada
void* carga(void* arg) {
	printf("[HILO DE CARGA] Comienzo mi ejecución...\n");

	sem_wait(&sem_carga);    /* espero a que clasificación acabe */

	printf("[HILO DE CARGA] Cargando maleta %s en el avión...\n", (char *)arg);
	sleep(tiempo_aleatorio(1, 3));

	// Aviso a facturación de que la maleta ha sido embarcada
	// saco los datos de la maleta y vuelo
	int num;
	char vuelo[16]; 
	if (sscanf((char *)arg, "M%d -- %15s", &num, vuelo) == 2) { // devuelve cuantas cosas ha leido, queremos 2
		// lo apunto en la MEMORIA COMPARTIDA:
		shmp->maleta_embarcada = num;  //maleta
		strcpy(shmp->vuelo, vuelo);  //vuelo
		printf("[HILO DE CARGA] Maleta %s embarcada. Notificando a facturación...\n", (char *)arg);

		// Doy la SEÑAL (después de escribir) para avisar a pasajero de que la maleta ha sido embarcada
		kill(shmp->pid_facturacion, SENAL_MALETA);
	}

	sem_post(&sem_escaneo); // devuelvo el turno a escaneo, semaforos otra vez 1,0,0

	return NULL;
}

//---------------------------------------------------------------------------------

//Creamos una funcion para poder pasarle la direccion de codigo a la que saltar
void avisar_pasajero(int senal) {
	printf("[Proceso Facturación] Aviso al pasajero: maleta %d cargada en el vuelo %s\n", shmp->maleta_embarcada, shmp->vuelo);
}

//Ctrl+C en Facturacion --> cerramos lo que usa este proceso y salgo
void fin_facturacion(int senal) {
	printf("[Proceso Facturación] Recibido Ctrl+C, cierro la cola y la memoria...\n");
	mq_close(cola); //cerramos acceso a la cola
	munmap(shmp, sizeof(struct shmbuf)); //desconectamos memoria compartida
	close(fd); //cierre descriptor memoria compartida
	exit(0);
}

//Ctrl+C en Clasificacion --> destruyo los semaforos, cierro la cola y la memoria y salgo
void fin_clasificacion(int senal) {
	printf("[Proceso Clasificación] Recibido Ctrl+C, destruyo semáforos y cierro la cola y la memoria...\n");
	
	//destruimos los 3 semaforos
	sem_destroy(&sem_escaneo);
	sem_destroy(&sem_clasificacion);
	sem_destroy(&sem_carga);

	mq_close(cola); //cerramos acceso a la cola
	munmap(shmp, sizeof(struct shmbuf)); //desconectamos memoria compartida
	close(fd); //cerramos el descriptor de la memoria compartida

	exit(0); //termina proceso entero (incluidos hilos)
}

int main(int argc, char* argv[]) {

	//Atributos de la cola: 10 mensajes de 128 bytes como max
	attr.mq_flags = 0;
	attr.mq_maxmsg = MAX_MALETAS;
	attr.mq_msgsize = TAM_MENSAJE;
	attr.mq_curmsgs = 0;

	//La abre el padre antes del fork, asi que los 2 hijos heredan el descriptor
    cola = mq_open(COLA, O_RDWR | O_CREAT, 0644, &attr);
    if (cola == (mqd_t)-1) { //si falla no podemos seguir (exit)
        perror("[Proceso Padre] Error al abrir la cola");
        exit(1);
    }

	/*MEMORIA COMPARTIDA*/
	fd = shm_open(SHM_MEMORIA, O_CREAT | O_RDWR, 0600); // crea o abre la memoria compartida con permisos de lectura y escritura
	if (fd == -1) //si el descriptor es -1, ha habido un error y no podemos seguir
		err(EXIT_FAILURE, "shm_open");

	if (ftruncate(fd, sizeof(struct shmbuf)) == -1)  // pone el tamaño de la memoria compartida al de la estructura shmbuf
		err(EXIT_FAILURE, "ftruncate");


	//mapeamos la memoria compartida para poder acceder a ella desde el programa
	shmp = mmap(NULL, sizeof(*shmp), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
	if (shmp == MAP_FAILED)
		err(EXIT_FAILURE, "mmap");


	//valores iniciales de la memoria compartida
	//antes del fork para que los datos esten lsitos cuando nazcan los hijos
	shmp->maleta_embarcada = -1; //0 es la primera maleta, ponemos -1 xq todavia no hay ninguna maleta embarcada
	strcpy(shmp->vuelo, "");


	pid_facturacion = fork(); //creamos el primer hijo (facturacion)
	
	if (pid_facturacion != 0) { //si es distinto de 0, es el padre (el hijo devuelve 0)
		
		pid_clasificacion = fork(); //como somos el padre, creamos otro hijo (clasificacion)
		
		if (pid_clasificacion != 0) { //comprobamos otra vez si seguimos siendo el padre
			/* Proceso padre */
			shmp->pid_facturacion = pid_facturacion;

			//el padre ignora Ctrl+C para poder esperar a los hijos y limpiar al final
			signal(SIGINT, SIG_IGN);

			//espera a que terminen los hijos (facturacion y clasificacion)
			printf("[Proceso Padre] Esperando a que terminen mis hijos...\n");
			wait(NULL);
			wait(NULL);

			//los hijos ya han terminado asiq borramos cola y memoria compartida (solo lo hace el padre, al terminar los dos waits)
			printf("[Proceso Padre] Borrando la cola de mensajes y la memoria compartida...\n");
			mq_close(cola); //cerramos acceso a cola
			mq_unlink(COLA); //eliminamos cola 
			munmap(shmp, sizeof(struct shmbuf)); //desconectamos memoria compartida del padre
			close(fd);
			shm_unlink(SHM_MEMORIA); //borramos el objeto como tal de memoria compartida

			printf("[Proceso Padre] Ejecución finalizada.\n");

		} else {
			/* Proceso Clasificación */
			printf("[Proceso Clasificación] Comienzo mi ejecución...\n");
		
			// Inicializamos los semáforos una vez antes del bucle------------------
			// sem_init(&sem, 0, valor) -> el 0 = solo lo usan los hilos de este proceso //// 1 -> compartir entre procesos

			int res = sem_init(&sem_escaneo, 0, 1); //escaneo puede empezar ya
			if (res == -1) { //comprobamos si el resultado de la inicialización del semaforo ha dado error o no (-1)
				perror("[Proceso Clasificación] Error de inicialización del semáforo de escaneo");
				exit(1);
			}

			res = sem_init(&sem_clasificacion, 0, 0); // los demas esperan
			if (res == -1) {
				perror("[Proceso Clasificación] Error de inicialización del semáforo de clasificación");
				exit(1);
			}

			res = sem_init(&sem_carga, 0, 0);
			if (res == -1) {
				perror("[Proceso Clasificación] Error de inicialización del semáforo de carga");
				exit(1);
			}
			//-------------------------------------------------------

			//con Ctrl+C se destruyen los semaforos y se cierra todo
			//lo hacemos despues de los sem_init para q el manejador no destruya semaforos que todavia no existen
			signal(SIGINT, fin_clasificacion);

			// Preparo los hilos:
			char mensaje[TAM_MENSAJE];  //escribimos el texto (de la maleta) que va por la cola
			pthread_t hilo_escaneo, hilo_clasificacion, hilo_carga; //defino los hilos

		while (1) { // solo se cierra con Ctrl+C
			//Espero una maleta desde facturacion, si la cola esta vacia, me quedo bloqueado (dormido)
			
			if (mq_receive(cola, mensaje, TAM_MENSAJE, NULL) == -1) {
				perror("[Proceso Clasificación] Error en mq_receive");
				exit(1);  //si falla la cola no podemos seguir
			}

			printf("\n[Proceso Clasificación] Recibida: %s\n", mensaje);

			//lanzo los 3 hilos a la vez pero los semáforos los ponen en fila
			pthread_create(&hilo_escaneo, NULL, escaneo, mensaje);
			pthread_create(&hilo_clasificacion, NULL, clasificacion, mensaje);
			pthread_create(&hilo_carga, NULL, carga, mensaje);

			//espero a que acaben los 3 antes de coger otra maleta porque si no "mensaje" cambiaría mientras lo leen
			pthread_join(hilo_escaneo, NULL);
			pthread_join(hilo_clasificacion, NULL);
			pthread_join(hilo_carga, NULL);
		}

		}
	} else {
		/* Proceso Facturación */
		printf("[Proceso Facturación] Comienzo mi ejecución...\n");
		int num_maleta = 0; //contador de maletas

		char mensaje[TAM_MENSAJE]; //escribir el texto que va por la cola

		signal(SENAL_MALETA, avisar_pasajero); //cuando "Carga" avise de que la maleta esta embarcada, avisamos al pasajero
		signal(SIGINT, fin_facturacion); //con Ctrl+C se cierra la cola y la memoria de facturacion


		char *vuelos[] = {"VUELO1", "VUELO2", "VUELO3"}; //simulamos distintos vuelos

		while (1) {

			sleep(tiempo_aleatorio(3, 7)); //simula el tiempo que tarda un pasajero en facturar
			printf("[Proceso Facturación] Facturada maleta nº %d. Enviando a clasificación...\n", num_maleta);
			
			sprintf(mensaje, "M%d -- %s", num_maleta, vuelos[num_maleta % 3]); //defino lo que va dentro del mensaje --> M(n) -- VUELOx

			//mq_send se bloquea si la cola está llena (10 huecos): el pasajero espera a que haya hueco
			//el do-while es porque la señal SIGUSR1 de Carga puede interrumpir mq_send --> reintento
			int resultado;

			do {
				resultado = mq_send(cola, mensaje, strlen(mensaje) + 1, 0); // strlen+1 para incluir el '\0'
			} while (resultado == -1 && errno == EINTR);

			if (resultado == -1) { // cualquier otro error: aviso y termino
				perror("[Facturación] Error al enviar el mensaje");
				exit(1);
			}

			printf("[Proceso Facturación] Maleta nº %d ya está en la cola.\n", num_maleta); // si sale tarde
			
			num_maleta++; //preparo la siguiente maleta
			}
	}

	exit(0);
}
