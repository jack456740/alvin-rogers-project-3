/* server_client.c
 *
 * Thread-per-client logic handling commands and message routing.
 * Works with your list.c/list.h that define:
 *   struct node { char username[30]; int socket; struct node *next; }
 *   struct node* insertFirstU(struct node *head, int socket, char *username);
 *   struct node* findU(struct node *head, char* username);
 *
 * Uses extern locks declared in server.c:
 *   extern int numReaders;
 *   extern pthread_mutex_t rw_lock;
 *   extern pthread_mutex_t mutex;
 *
 * and externs:
 *   extern struct node *head;
 *   extern char *server_MOTD;
 *
 * Note: Add -pthread when compiling.
 */

#include "server.h"
#include "list.h"

#include <ctype.h>
#include <errno.h>

#define MAXROOMNAME 32
#define MAXARG 80

/* externs from server.c */
extern int numReaders;
extern pthread_mutex_t rw_lock;
extern pthread_mutex_t mutex;

extern struct node *head;
extern char const *server_MOTD;

/* Local room & DM structures */
typedef struct room_member {
    int socket;
    struct room_member *next;
} room_member_t;

typedef struct room {
    char name[MAXROOMNAME];
    room_member_t *members;
    struct room *next;
} room_t;

typedef struct dm_conn {
    int a; // socket of user a
    int b; // socket of user b (bidirectional)
    struct dm_conn *next;
} dm_conn_t;

/* Globals for rooms and DMs (protected by same rw_lock/mutex) */
static room_t *rooms_head = NULL;
static dm_conn_t *dm_head = NULL;

/* Reader/writer helpers using the external locks/counter */
static void reader_enter(void) {
    pthread_mutex_lock(&mutex);
    numReaders++;
    if (numReaders == 1) pthread_mutex_lock(&rw_lock);
    pthread_mutex_unlock(&mutex);
}

static void reader_exit(void) {
    pthread_mutex_lock(&mutex);
    numReaders--;
    if (numReaders == 0) pthread_mutex_unlock(&rw_lock);
    pthread_mutex_unlock(&mutex);
}

static void writer_enter(void) {
    pthread_mutex_lock(&rw_lock);
}

static void writer_exit(void) {
    pthread_mutex_unlock(&rw_lock);
}

/* Utility: trim whitespace */
char *trimwhitespace(char *str) {
    char *end;
    while (isspace((unsigned char)*str)) str++;
    if (*str == 0) return str;
    end = str + strlen(str) - 1;
    while (end > str && isspace((unsigned char)*end)) end--;
    end[1] = '\0';
    return str;
}

/* Safe send */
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

/* Room helpers (writer-locked by caller when modifying) */
static room_t *find_room(const char *name) {
    room_t *r = rooms_head;
    while (r) {
        if (strcmp(r->name, name) == 0) return r;
        r = r->next;
    }
    return NULL;
}

static int create_room(const char *name) {
    if (!name || strlen(name) == 0 || strlen(name) >= MAXROOMNAME) return -1;
    writer_enter();
    if (find_room(name) != NULL) {
        writer_exit();
        return 0; // already exists -> success
    }
    room_t *r = malloc(sizeof(room_t));
    if (!r) { writer_exit(); return -1; }
    strncpy(r->name, name, MAXROOMNAME-1); r->name[MAXROOMNAME-1] = '\0';
    r->members = NULL;
    r->next = rooms_head;
    rooms_head = r;
    writer_exit();
    return 0;
}

/* Add socket to room (idempotent) */
static int join_room_by_socket(const char *roomname, int sock) {
    if (!roomname) return -1;
    writer_enter();
    room_t *r = find_room(roomname);
    if (!r) {
        /* aut-create room if desired */
        r = malloc(sizeof(room_t));
        if (!r) { writer_exit(); return -1; }
        strncpy(r->name, roomname, MAXROOMNAME-1); r->name[MAXROOMNAME-1] = '\0';
        r->members = NULL;
        r->next = rooms_head;
        rooms_head = r;
    }
    room_member_t *m = r->members;
    while (m) {
        if (m->socket == sock) { writer_exit(); return 0; } // already member
        m = m->next;
    }
    room_member_t *nm = malloc(sizeof(room_member_t));
    if (!nm) { writer_exit(); return -1; }
    nm->socket = sock;
    nm->next = r->members;
    r->members = nm;
    writer_exit();
    return 0;
}

/* Remove socket from a room (if exists) */
static int leave_room_by_socket(const char *roomname, int sock) {
    if (!roomname) return -1;
    writer_enter();
    room_t *r = find_room(roomname);
    if (!r) { writer_exit(); return -1; }
    room_member_t *cur = r->members, *prev = NULL;
    while (cur) {
        if (cur->socket == sock) {
            if (prev) prev->next = cur->next; else r->members = cur->next;
            free(cur);
            writer_exit();
            return 0;
        }
        prev = cur; cur = cur->next;
    }
    writer_exit();
    return -1;
}

/* Remove socket from all rooms */
static void remove_socket_from_all_rooms(int sock) {
    writer_enter();
    room_t *r = rooms_head;
    while (r) {
        room_member_t *cur = r->members, *prev = NULL;
        while (cur) {
            if (cur->socket == sock) {
                room_member_t *tmp = cur;
                if (prev) prev->next = cur->next; else r->members = cur->next;
                cur = cur->next;
                free(tmp);
                continue;
            }
            prev = cur;
            cur = cur->next;
        }
        r = r->next;
    }
    writer_exit();
}

/* List rooms to socket */
static void list_rooms_to_socket(int outsock) {
    char buf[4096];
    int off = 0;
    reader_enter();
    room_t *r = rooms_head;
    off += snprintf(buf + off, sizeof(buf) - off, "Rooms:\n");
    while (r) {
        off += snprintf(buf + off, sizeof(buf) - off, " - %s (members:", r->name);
        room_member_t *m = r->members;
        int first = 1;
        while (m) {
            /* lookup username for socket */
            struct node *u = NULL;
            /* find user: traverse head list (reader) */
            struct node *curu = head;
            while (curu) {
                if (curu->socket == m->socket) { u = curu; break; }
                curu = curu->next;
            }
            if (!first) off += snprintf(buf + off, sizeof(buf) - off, ",");
            if (u) off += snprintf(buf + off, sizeof(buf) - off, "%s", u->username);
            else off += snprintf(buf + off, sizeof(buf) - off, "%d", m->socket);
            first = 0;
            m = m->next;
        }
        off += snprintf(buf + off, sizeof(buf) - off, ")\n");
        if (off > (int)(sizeof(buf) - 200)) {
            safe_send_all(outsock, buf, off);
            off = 0;
            memset(buf, 0, sizeof(buf));
        }
        r = r->next;
    }
    reader_exit();
    if (off > 0) safe_send_all(outsock, buf, off);
}

/* DM helpers */
static dm_conn_t *find_dm_pair(int a, int b) {
    dm_conn_t *d = dm_head;
    while (d) {
        if ((d->a == a && d->b == b) || (d->a == b && d->b == a)) return d;
        d = d->next;
    }
    return NULL;
}

static int add_dm_pair(int a, int b) {
    if (a == b) return -1;
    writer_enter();
    if (find_dm_pair(a, b) != NULL) { writer_exit(); return 0; } // already exists
    dm_conn_t *n = malloc(sizeof(dm_conn_t));
    if (!n) { writer_exit(); return -1; }
    n->a = a; n->b = b; n->next = dm_head; dm_head = n;
    writer_exit();
    return 0;
}

static int remove_dm_pair(int a, int b) {
    writer_enter();
    dm_conn_t *cur = dm_head, *prev = NULL;
    while (cur) {
        if ((cur->a == a && cur->b == b) || (cur->a == b && cur->b == a)) {
            if (prev) prev->next = cur->next; else dm_head = cur->next;
            free(cur);
            writer_exit();
            return 0;
        }
        prev = cur; cur = cur->next;
    }
    writer_exit();
    return -1;
}

/* Remove all dm pairs involving sock */
static void remove_dm_pairs_for_socket(int sock) {
    writer_enter();
    dm_conn_t *cur = dm_head, *prev = NULL;
    while (cur) {
        if (cur->a == sock || cur->b == sock) {
            dm_conn_t *tmp = cur;
            if (prev) prev->next = cur->next; else dm_head = cur->next;
            cur = cur->next;
            free(tmp);
            continue;
        }
        prev = cur; cur = cur->next;
    }
    writer_exit();
}

/* Helper: get username by socket (reader-locked by caller or safe to call under reader_enter) */
static int get_username_by_socket(int sock, char *out, size_t outlen) {
    reader_enter();
    struct node *cur = head;
    while (cur) {
        if (cur->socket == sock) {
            strncpy(out, cur->username, outlen-1);
            out[outlen-1] = '\0';
            reader_exit();
            return 0;
        }
        cur = cur->next;
    }
    reader_exit();
    return -1;
}

/* Helper: find socket by username */
static int get_socket_by_username(const char *username) {
    int s = -1;
    reader_enter();
    struct node *cur = head;
    while (cur) {
        if (strcmp(cur->username, username) == 0) { s = cur->socket; break; }
        cur = cur->next;
    }
    reader_exit();
    return s;
}

/* Remove user node from head by socket (writer-locked inside) */
static void remove_user_node_by_socket(int sock) {
    writer_enter();
    struct node *cur = head, *prev = NULL;
    while (cur) {
        if (cur->socket == sock) {
            if (prev) prev->next = cur->next; else head = cur->next;
            free(cur);
            break;
        }
        prev = cur; cur = cur->next;
    }
    writer_exit();
}

/* Build recipient set for a message: room members + DM partners, excluding sender.
   We'll use a small fixed-size array since max clients is small in this exercise.
*/
#define MAX_RECIP 128
static int build_recipient_list_for_sender(int sender_sock, int *out_list, int *out_count) {
    int count = 0;
    int seen[MAX_RECIP];
    memset(seen, 0, sizeof(seen));

    /* Add members of rooms sender is in */
    reader_enter();
    room_t *r = rooms_head;
    while (r) {
        room_member_t *m = r->members;
        int sender_in_room = 0;
        while (m) {
            if (m->socket == sender_sock) { sender_in_room = 1; break; }
            m = m->next;
        }
        if (sender_in_room) {
            /* add all other members */
            m = r->members;
            while (m) {
                int s = m->socket;
                if (s != sender_sock) {
                    int already = 0;
                    for (int i = 0; i < count; ++i) if (out_list[i] == s) { already = 1; break; }
                    if (!already && count < MAX_RECIP) out_list[count++] = s;
                }
                m = m->next;
            }
        }
        r = r->next;
    }
    reader_exit();

    /* Add DM partners */
    reader_enter();
    dm_conn_t *d = dm_head;
    while (d) {
        if (d->a == sender_sock) {
            int s = d->b;
            int already = 0;
            for (int i = 0; i < count; ++i) if (out_list[i] == s) { already = 1; break; }
            if (!already && count < MAX_RECIP) out_list[count++] = s;
        } else if (d->b == sender_sock) {
            int s = d->a;
            int already = 0;
            for (int i = 0; i < count; ++i) if (out_list[i] == s) { already = 1; break; }
            if (!already && count < MAX_RECIP) out_list[count++] = s;
        }
        d = d->next;
    }
    reader_exit();

    *out_count = count;
    return 0;
}

/* Main client thread */
void *client_receive(void *ptr) {
    int client = *(int *)ptr;
    free(ptr);
    pthread_detach(pthread_self());

    char buffer[MAXBUFF];
    char tmpbuf[MAXBUFF + 128];
    ssize_t received;

    /* create guest username and add to head */
    char guestname[32];
    snprintf(guestname, sizeof(guestname), "guest%d", client);

    writer_enter();
    head = insertFirstU(head, client, guestname);
    writer_exit();

    /* by default, auto-join Lobby */
    create_room(DEFAULT_ROOM);
    join_room_by_socket(DEFAULT_ROOM, client);

    /* send MOTD */
    safe_send_all(client, server_MOTD, strlen(server_MOTD));

    while (1) {
        memset(buffer, 0, sizeof(buffer));
        received = recv(client, buffer, sizeof(buffer)-1, 0);
        if (received <= 0) break; /* disconnect */

        /* trim trailing \r\n */
        while (received > 0 && (buffer[received-1] == '\n' || buffer[received-1] == '\r')) {
            buffer[received-1] = '\0'; --received;
        }
        if (received <= 0) continue;

        /* Copy original message for potential broadcast */
        char sbuf[MAXBUFF];
        strncpy(sbuf, buffer, sizeof(sbuf)-1); sbuf[sizeof(sbuf)-1] = '\0';

        /* Tokenize */
        char work[MAXBUFF];
        strncpy(work, buffer, sizeof(work)-1);
        work[sizeof(work)-1] = '\0';
        char *args[MAXARG];
        int nargs = 0;
        char *saveptr = NULL;
        char *tok = strtok_r(work, " \t", &saveptr);
        while (tok && nargs < MAXARG-1) {
            args[nargs++] = trimwhitespace(tok);
            tok = strtok_r(NULL, " \t", &saveptr);
        }
        args[nargs] = NULL;

        if (nargs == 0) { safe_send_all(client, "chat>", 5); continue; }

        /* Handle commands */
        if (strcmp(args[0], "create") == 0) {
            if (nargs < 2) {
                safe_send_all(client, "Usage: create <room>\nchat>", 21);
                continue;
            }
            if (create_room(args[1]) == 0) {
                snprintf(tmpbuf, sizeof(tmpbuf), "Room '%s' created.\nchat>", args[1]);
            } else {
                snprintf(tmpbuf, sizeof(tmpbuf), "Failed to create room '%s'\nchat>", args[1]);
            }
            safe_send_all(client, tmpbuf, strlen(tmpbuf));
            continue;
        }
        else if (strcmp(args[0], "join") == 0) {
            if (nargs < 2) { safe_send_all(client, "Usage: join <room>\nchat>", 22); continue; }
            if (join_room_by_socket(args[1], client) == 0) {
                snprintf(tmpbuf, sizeof(tmpbuf), "Joined room '%s'\nchat>", args[1]);
            } else {
                snprintf(tmpbuf, sizeof(tmpbuf), "Failed to join '%s'\nchat>", args[1]);
            }
            safe_send_all(client, tmpbuf, strlen(tmpbuf));
            continue;
        }
        else if (strcmp(args[0], "leave") == 0) {
            if (nargs < 2) { safe_send_all(client, "Usage: leave <room>\nchat>", 23); continue; }
            if (leave_room_by_socket(args[1], client) == 0) {
                snprintf(tmpbuf, sizeof(tmpbuf), "Left room '%s'\nchat>", args[1]);
            } else {
                snprintf(tmpbuf, sizeof(tmpbuf), "Failed to leave '%s'\nchat>", args[1]);
            }
            safe_send_all(client, tmpbuf, strlen(tmpbuf));
            continue;
        }
        else if (strcmp(args[0], "rooms") == 0) {
            list_rooms_to_socket(client);
            safe_send_all(client, "chat>", 5);
            continue;
        }
        else if (strcmp(args[0], "users") == 0) {
            /* send user list */
            char out[2048]; int off = 0;
            off += snprintf(out + off, sizeof(out) - off, "Users:\n");
            reader_enter();
            struct node *cur = head;
            while (cur) {
                off += snprintf(out + off, sizeof(out) - off, " - %s\n", cur->username);
                cur = cur->next;
                if (off > (int)(sizeof(out) - 200)) {
                    safe_send_all(client, out, off);
                    off = 0;
                    memset(out, 0, sizeof(out));
                }
            }
            reader_exit();
            if (off > 0) safe_send_all(client, out, off);
            safe_send_all(client, "chat>", 5);
            continue;
        }
        else if (strcmp(args[0], "login") == 0) {
            if (nargs < 2) { safe_send_all(client, "Usage: login <username>\nchat>", 28); continue; }
            /* rename */
            writer_enter();
            struct node *cur = head;
            int ok = 0;
            while (cur) {
                if (cur->socket == client) {
                    strncpy(cur->username, args[1], sizeof(cur->username)-1);
                    cur->username[sizeof(cur->username)-1] = '\0';
                    ok = 1; break;
                }
                cur = cur->next;
            }
            writer_exit();
            if (ok) safe_send_all(client, "Username updated.\nchat>", 21+6);
            else safe_send_all(client, "Failed to update username\nchat>", 31);
            continue;
        }
        else if (strcmp(args[0], "connect") == 0) {
            if (nargs < 2) { safe_send_all(client, "Usage: connect <username>\nchat>", 30); continue; }
            int target = get_socket_by_username(args[1]);
            if (target <= 0) {
                safe_send_all(client, "User not found.\nchat>", 21);
                continue;
            }
            if (add_dm_pair(client, target) == 0) {
                safe_send_all(client, "DM connected.\nchat>", 19);
            } else {
                safe_send_all(client, "Failed to create DM.\nchat>", 27);
            }
            continue;
        }
        else if (strcmp(args[0], "disconnect") == 0) {
            if (nargs < 2) { safe_send_all(client, "Usage: disconnect <username>\nchat>", 33); continue; }
            int target = get_socket_by_username(args[1]);
            if (target <= 0) { safe_send_all(client, "User not found.\nchat>", 21); continue; }
            if (remove_dm_pair(client, target) == 0) {
                safe_send_all(client, "DM disconnected.\nchat>", 22);
            } else {
                safe_send_all(client, "No DM to disconnect.\nchat>", 26);
            }
            continue;
        }
        else if (strcmp(args[0], "help") == 0) {
            const char *helpmsg = "login <username> - login\ncreate <room> - create room\njoin <room> - join room\nleave <room> - leave room\nusers - list users\nrooms - list rooms\nconnect <user> - DM\ndisconnect <user> - stop DM\nexit/logout - leave\n";
            safe_send_all(client, helpmsg, strlen(helpmsg));
            safe_send_all(client, "chat>", 5);
            continue;
        }
        else if (strcmp(args[0], "exit") == 0 || strcmp(args[0], "logout") == 0) {
            /* cleanup and close */
            break;
        }

        /* Otherwise it's a chat message: route to recipients (rooms + DMs) */
        int recipients[MAX_RECIP];
        int rcount = 0;
        build_recipient_list_for_sender(client, recipients, &rcount);

        char sendername[64];
        if (get_username_by_socket(client, sendername, sizeof(sendername)) != 0) strncpy(sendername, "unknown", sizeof(sendername)-1);

        snprintf(tmpbuf, sizeof(tmpbuf), "::%s> %s\nchat>", sendername, sbuf);

        for (int i = 0; i < rcount; ++i) {
            safe_send_all(recipients[i], tmpbuf, strlen(tmpbuf));
        }
        /* if no recipients, you might echo back or ignore; we'll just continue */
    } /* end receive loop */

    /* On disconnect: remove from rooms, remove DM pairs, remove from head */
    remove_socket_from_all_rooms(client);
    remove_dm_pairs_for_socket(client);
    remove_user_node_by_socket(client);
    close(client);
    return NULL;
}
