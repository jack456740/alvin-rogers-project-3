/* server.c
 *
 * Full server implementation (single file) that integrates with your list.c/list.h.
 *
 * Compile together with list.c
 *
 * Notes:
 *  - This file uses the struct node { char username[30]; int socket; struct node *next; }
 *    as defined in your list.h.
 *  - The code implements basic commands: login, users, exit/logout. Broadcasting is global.
 *  - Rooms and DM support are TODO (hooks left in comments).
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>

#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>

#include <signal.h>
#include <pthread.h>

#include "list.h"   // provides struct node, insertFirstU(), findU()

/* Application defines (should match your header defines) */
#define TRUE   1
#define FALSE  0
#define PORT 8888
#define DEFAULT_ROOM "Lobby"
#define MAXBUFF 2096
#define BACKLOG 10

/* Globals */
int chat_serv_sock_fd = -1; // server socket

/* Synchronization: use these exactly as requested in project */
int numReaders = 0;
pthread_mutex_t mutex = PTHREAD_MUTEX_INITIALIZER;   // protects numReaders
pthread_mutex_t rw_lock = PTHREAD_MUTEX_INITIALIZER; // readers/writers lock

char const *server_MOTD = "Thanks for connecting to the BisonChat Server.\n\nchat>";

struct node *head = NULL; /* head of the user list - defined in server.c (list.c uses functions) */

/* Function prototypes */
int get_server_socket();
int start_server(int serv_socket, int backlog);
int accept_client(int serv_sock);
void sigintHandler(int sig_num);
void *client_receive(void *ptr);

/* Reader/writer helpers using the provided mutex and rw_lock */
static void reader_enter(void) {
    pthread_mutex_lock(&mutex);
    numReaders++;
    if (numReaders == 1) {
        pthread_mutex_lock(&rw_lock); /* first reader locks writers */
    }
    pthread_mutex_unlock(&mutex);
}

static void reader_exit(void) {
    pthread_mutex_lock(&mutex);
    numReaders--;
    if (numReaders == 0) {
        pthread_mutex_unlock(&rw_lock); /* last reader unlocks writers */
    }
    pthread_mutex_unlock(&mutex);
}

static void writer_enter(void) {
    pthread_mutex_lock(&rw_lock);
}

static void writer_exit(void) {
    pthread_mutex_unlock(&rw_lock);
}

/* Simple safe send (loop until all bytes sent or error) */
static ssize_t safe_send_all(int sockfd, const char *buf, size_t len) {
    size_t total = 0;
    while (total < len) {
        ssize_t n = send(sockfd, buf + total, len - total, 0);
        if (n <= 0) {
            if (n < 0 && errno == EINTR) continue;
            return -1;
        }
        total += n;
    }
    return (ssize_t)total;
}

/* Create default room stub (replace with real create_room() if implemented) */
static int create_default_room(void) {
    /* If you later implement rooms, call create_room(DEFAULT_ROOM) here. */
    printf("Default room '%s' created (stub).\n", DEFAULT_ROOM);
    return 0;
}

/* Cleanup: close all client sockets and free the user list */
static void cleanup_and_close_users(void) {
    writer_enter();

    struct node *cur = head;
    struct node *next = NULL;
    const char *shutdown_msg = "Server is shutting down. Goodbye.\n";

    while (cur) {
        if (cur->socket > 0) {
            /* best-effort notify; ignore return value */
            send(cur->socket, shutdown_msg, strlen(shutdown_msg), 0);
            close(cur->socket);
        }
        next = cur->next;
        free(cur);
        cur = next;
    }
    head = NULL;

    writer_exit();
}

/* SIGINT handler to gracefully shutdown */
void sigintHandler(int sig_num) {
    (void)sig_num;
    printf("\nSIGINT received. Shutting down server...\n");

    cleanup_and_close_users();

    if (chat_serv_sock_fd > 0) close(chat_serv_sock_fd);

    pthread_mutex_destroy(&mutex);
    pthread_mutex_destroy(&rw_lock);

    printf("Server terminated cleanly.\n");
    exit(0);
}

/* Create and bind server socket */
int get_server_socket() {
    int opt = 1;
    int master_socket;
    struct sockaddr_in address;

    if ((master_socket = socket(AF_INET, SOCK_STREAM, 0)) < 0) {
        perror("socket");
        exit(EXIT_FAILURE);
    }

    if (setsockopt(master_socket, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
        perror("setsockopt");
        close(master_socket);
        exit(EXIT_FAILURE);
    }

    memset(&address, 0, sizeof(address));
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = INADDR_ANY;
    address.sin_port = htons(PORT);

    if (bind(master_socket, (struct sockaddr *)&address, sizeof(address)) < 0) {
        perror("bind");
        close(master_socket);
        exit(EXIT_FAILURE);
    }

    return master_socket;
}

/* Start listening */
int start_server(int serv_socket, int backlog) {
    if (listen(serv_socket, backlog) == -1) {
        perror("listen");
        return -1;
    }
    return 0;
}

/* Accept a single client (returns fd or -1) */
int accept_client(int serv_sock) {
    int client_fd = -1;
    struct sockaddr_storage client_addr;
    socklen_t sin_size = sizeof(client_addr);

    client_fd = accept(serv_sock, (struct sockaddr *)&client_addr, &sin_size);
    if (client_fd == -1) {
        perror("accept");
        return -1;
    }
    return client_fd;
}

/* Helper: broadcast message to all users except sender_sock (0 to send to all) */
static void broadcast_to_all(const char *msg, int sender_sock) {
    reader_enter();
    struct node *cur = head;
    while (cur) {
        if (cur->socket > 0 && cur->socket != sender_sock) {
            safe_send_all(cur->socket, msg, strlen(msg));
        }
        cur = cur->next;
    }
    reader_exit();
}

/* Remove a user by socket and free its node (returns 0 on removed, -1 not found) */
static int remove_user_by_socket(int sock) {
    writer_enter();
    struct node *cur = head;
    struct node *prev = NULL;
    while (cur) {
        if (cur->socket == sock) {
            if (prev) prev->next = cur->next;
            else head = cur->next;
            free(cur);
            writer_exit();
            return 0;
        }
        prev = cur;
        cur = cur->next;
    }
    writer_exit();
    return -1;
}

/* Find node by socket (returns pointer or NULL) - uses reader lock */
static struct node *find_by_socket(int sock) {
    reader_enter();
    struct node *cur = head;
    while (cur) {
        if (cur->socket == sock) {
            reader_exit();
            return cur;
        }
        cur = cur->next;
    }
    reader_exit();
    return NULL;
}

/* Send a list of users to socket */
static void send_users_list(int to_sock) {
    char buf[MAXBUFF];
    memset(buf, 0, sizeof(buf));
    int offset = 0;
    offset += snprintf(buf + offset, sizeof(buf) - offset, "Connected users:\n");

    reader_enter();
    struct node *cur = head;
    while (cur) {
        offset += snprintf(buf + offset, sizeof(buf) - offset, " - %s\n", cur->username);
        if (offset > (int)(sizeof(buf) - 200)) { /* flush early if buffer nearly full */
            safe_send_all(to_sock, buf, strlen(buf));
            offset = 0;
            memset(buf, 0, sizeof(buf));
        }
        cur = cur->next;
    }
    reader_exit();

    if (offset > 0) safe_send_all(to_sock, buf, strlen(buf));
}

/* Thread function to handle client */
void *client_receive(void *ptr) {
    int client_fd = *((int *)ptr);
    free(ptr); /* free the malloc'ed pointer passed from main */

    pthread_detach(pthread_self());

    char buffer[MAXBUFF];
    ssize_t nbytes;

    /* Create guest username */
    char guestname[64];
    snprintf(guestname, sizeof(guestname), "guest%d", client_fd);

    /* Insert user into list (writer) */
    writer_enter();
    head = insertFirstU(head, client_fd, guestname);
    writer_exit();

    /* Send MOTD */
    safe_send_all(client_fd, server_MOTD, strlen(server_MOTD));

    while (1) {
        memset(buffer, 0, sizeof(buffer));
        nbytes = recv(client_fd, buffer, sizeof(buffer) - 1, 0);
        if (nbytes <= 0) {
            /* client disconnected or error */
            break;
        }

        /* Trim newline/carriage return */
        while (nbytes > 0 && (buffer[nbytes - 1] == '\n' || buffer[nbytes - 1] == '\r')) {
            buffer[nbytes - 1] = '\0';
            nbytes--;
        }
        if (nbytes <= 0) continue;

        /* Command parsing */
        if (strncmp(buffer, "login ", 6) == 0) {
            char *newname = buffer + 6;
            if (strlen(newname) == 0) {
                safe_send_all(client_fd, "Usage: login <username>\n", 23);
                continue;
            }

            /* Update username in list */
            writer_enter();
            struct node *me = head;
            while (me) {
                if (me->socket == client_fd) {
                    /* ensure safe copy */
                    strncpy(me->username, newname, sizeof(me->username) - 1);
                    me->username[sizeof(me->username) - 1] = '\0';
                    break;
                }
                me = me->next;
            }
            writer_exit();

            safe_send_all(client_fd, "Username updated.\n", 18);
            continue;
        }
        else if (strcmp(buffer, "users") == 0) {
            send_users_list(client_fd);
            continue;
        }
        else if (strcmp(buffer, "exit") == 0 || strcmp(buffer, "logout") == 0) {
            safe_send_all(client_fd, "Goodbye.\n", 8);
            break;
        }
        else if (strncmp(buffer, "create ", 7) == 0 ||
                 strncmp(buffer, "join ", 5) == 0 ||
                 strncmp(buffer, "leave ", 6) == 0 ||
                 strncmp(buffer, "rooms", 5) == 0 ||
                 strncmp(buffer, "connect ", 8) == 0 ||
                 strncmp(buffer, "disconnect ", 11) == 0) {
            /* Room and DM features are not implemented in this file.
               You should implement room management in list.c/list.h and
               call those functions here. For now, return a placeholder. */
            safe_send_all(client_fd, "Feature not implemented in this stub.\n", 36);
            continue;
        }

        /* Non-command: broadcast message to all other users */
        char msg[MAXBUFF + 128];
        struct node *me = find_by_socket(client_fd);
        const char *sender = me ? me->username : "unknown";
        int written = snprintf(msg, sizeof(msg), "%s: %s\n", sender, buffer);
        if (written > 0) {
            broadcast_to_all(msg, client_fd);
        }
    } /* end recv loop */

    /* Clean up this client */
    remove_user_by_socket(client_fd);
    close(client_fd);
    return NULL;
}

/* main: start server and accept clients */
int main(int argc, char **argv) {
    (void)argc;
    (void)argv;

    signal(SIGINT, sigintHandler);

    /* Create default room (stub) */
    if (create_default_room() != 0) {
        fprintf(stderr, "Warning: failed to create default room '%s'\n", DEFAULT_ROOM);
    }

    /* Setup server socket */
    chat_serv_sock_fd = get_server_socket();

    if (start_server(chat_serv_sock_fd, BACKLOG) == -1) {
        fprintf(stderr, "start server error\n");
        close(chat_serv_sock_fd);
        exit(1);
    }

    printf("Server Launched! Listening on PORT: %d\n", PORT);

    /* Accept loop */
    while (1) {
        int new_client_fd = accept_client(chat_serv_sock_fd);
        if (new_client_fd == -1) {
            /* accept error - continue to next */
            continue;
        }

        /* Allocate a small heap int so each thread has its own fd copy */
        int *pclient = malloc(sizeof(int));
        if (!pclient) {
            close(new_client_fd);
            continue;
        }
        *pclient = new_client_fd;

        pthread_t tid;
        if (pthread_create(&tid, NULL, client_receive, pclient) != 0) {
            perror("pthread_create");
            close(new_client_fd);
            free(pclient);
            continue;
        }
        /* thread detaches itself */
    }

    /* never reached but for completeness */
    close(chat_serv_sock_fd);
    return 0;
}

