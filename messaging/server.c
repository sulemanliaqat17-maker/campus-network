/*
  central_server.c
  Central server for NU-Information Exchange System (C version)
  - TCP on 5000 for authentication and routed messages
  - UDP on 6000 for heartbeats and admin broadcasts
  - Admin console (stdin) to send UDP broadcast
  - Multi-client handling using pthreads
  UI: ANSI colored, structured logs and admin prompt (professional TUI)
*/
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <time.h>
#include <errno.h>
#include <pthread.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#define TCP_PORT 5000
#define UDP_PORT 6000
#define MAX_CAMPUSES 16
#define NAME_LEN 32
#define BUF_SIZE 1024
/* ANSI color macros */
#define CLR_RESET "\033[0m"
#define CLR_YELLOW "\033[33m"
#define CLR_GREEN "\033[32m"
#define CLR_RED "\033[31m"
#define CLR_BLUE "\033[34m"
#define CLR_CYAN "\033[36m"
#define CLR_MAGENTA "\033[35m"
#define CLR_BOLD "\033[1m"
typedef struct {
    char campus[NAME_LEN];
    char password[64];
} CampusCred;
typedef struct {
    char campus[NAME_LEN];
    int sock; // TCP socket fd, -1 if not connected
    time_t last_heartbeat; // updated by UDP listener
} ConnectedCampus;
/* --- static credentials (example) --- */
CampusCred creds[] = {
    {"Lahore", "NU-LHR-123"},
    {"Karachi","NU-KHI-123"},
    {"Peshawar","NU-PSW-123"},
    {"CFD","NU-CFD-123"},
    {"Multan","NU-MLT-123"},
    {"", ""} /* sentinel */
};
ConnectedCampus connected[MAX_CAMPUSES];
pthread_mutex_t conn_mtx = PTHREAD_MUTEX_INITIALIZER;
/* Helper: find credential password for campus */
const char* find_password(const char *campus) {
    for (int i=0; creds[i].campus[0]; ++i) {
        if (strcmp(creds[i].campus, campus) == 0) return creds[i].password;
    }
    return NULL;
}
/* Add connected campus or update socket */
void register_connection(const char *campus, int sock) {
    pthread_mutex_lock(&conn_mtx);
    for (int i=0;i<MAX_CAMPUSES;i++){
        if (connected[i].sock == -1) {
            strncpy(connected[i].campus, campus, NAME_LEN-1);
            connected[i].campus[NAME_LEN-1]=0;
            connected[i].sock = sock;
            connected[i].last_heartbeat = time(NULL);
            pthread_mutex_unlock(&conn_mtx);
            return;
        }
        if (strcmp(connected[i].campus, campus) == 0) {
            connected[i].sock = sock;
            connected[i].last_heartbeat = time(NULL);
            pthread_mutex_unlock(&conn_mtx);
            return;
        }
    }
    pthread_mutex_unlock(&conn_mtx);
}
/* Remove connection on disconnect */
void unregister_connection(const char *campus) {
    pthread_mutex_lock(&conn_mtx);
    for (int i=0;i<MAX_CAMPUSES;i++){
        if (strcmp(connected[i].campus, campus)==0) {
            connected[i].sock = -1;
            connected[i].campus[0] = '\0';
            connected[i].last_heartbeat = 0;
            break;
        }
    }
    pthread_mutex_unlock(&conn_mtx);
}
/* Find sock for target campus, return -1 if not found */
int find_socket_for(const char *target) {
    int s = -1;
    pthread_mutex_lock(&conn_mtx);
    for (int i=0;i<MAX_CAMPUSES;i++){
        if (connected[i].sock != -1 && strcmp(connected[i].campus, target)==0) {
            s = connected[i].sock;
            break;
        }
    }
    pthread_mutex_unlock(&conn_mtx);
    return s;
}
/* timestamp helper */
static void time_prefix(char *buf, size_t sz) {
    time_t t = time(NULL);
    struct tm tm;
    localtime_r(&t, &tm);
    strftime(buf, sz, "[%H:%M:%S]", &tm);
}
/* UDP listener: receives heartbeat messages containing campus names */
void *udp_listener(void *arg) {
    int udp_sock = socket(AF_INET, SOCK_DGRAM, 0);
    if (udp_sock < 0) { perror("udp socket"); pthread_exit(NULL); }
    struct sockaddr_in addr;
    memset(&addr,0,sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(UDP_PORT);
    addr.sin_addr.s_addr = INADDR_ANY;
    if (bind(udp_sock, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
        perror("bind udp");
        close(udp_sock);
        pthread_exit(NULL);
    }
    char buf[BUF_SIZE];
    while (1) {
        struct sockaddr_in sender;
        socklen_t slen = sizeof(sender);
        memset(buf,0,sizeof(buf));
        ssize_t n = recvfrom(udp_sock, buf, sizeof(buf)-1, 0, (struct sockaddr*)&sender, &slen);
        if (n <= 0) continue;
        buf[n]=0;
        char ip[INET_ADDRSTRLEN];
        inet_ntop(AF_INET, &sender.sin_addr, ip, sizeof(ip));
        int port = ntohs(sender.sin_port);
        // update last heartbeat time for that campus
        pthread_mutex_lock(&conn_mtx);
        int found = 0;
        for (int i=0;i<MAX_CAMPUSES;i++){
            if (connected[i].sock != -1 && strcmp(connected[i].campus, buf)==0) {
                connected[i].last_heartbeat = time(NULL);
                found = 1;
                break;
            }
        }
        pthread_mutex_unlock(&conn_mtx);
        char tbuf[32]; time_prefix(tbuf, sizeof(tbuf));
        if (found)
            printf(CLR_CYAN "%s [<3] HEARTBEAT   " CLR_RESET "%s @ %s:%d\n", tbuf, buf, ip, port);
        else
            printf(CLR_RED "%s [!][HEARTBEAT UNKNOWN]   " CLR_RESET "%s @ %s:%d\n", tbuf, buf, ip, port);
        fflush(stdout);
    }
    close(udp_sock);
    pthread_exit(NULL);
}
/* Admin console thread to broadcast via UDP to 255.255.255.255 */
void *admin_console(void *arg) {
    int udp_sock = socket(AF_INET, SOCK_DGRAM, 0);
    if (udp_sock < 0) { perror("admin udp sock"); pthread_exit(NULL); }
    int on = 1;
    setsockopt(udp_sock, SOL_SOCKET, SO_BROADCAST, &on, sizeof(on));
    struct sockaddr_in baddr;
    memset(&baddr,0,sizeof(baddr));
    baddr.sin_family = AF_INET;
    baddr.sin_port = htons(UDP_PORT);
    baddr.sin_addr.s_addr = inet_addr("255.255.255.255");
    char line[BUF_SIZE];
    while (1) {
        printf("\n[1] View Connected Campuses\n[2] Broadcast Announcement\n[3] Exit Admin\n\n> Choice: ");
        fflush(stdout);
        if (!fgets(line, sizeof(line), stdin)) break;
        int choice = atoi(line);
        switch (choice) {
            case 1: {
                int count = 0;
                printf("Connected Campuses:\n");
                pthread_mutex_lock(&conn_mtx);
                for (int i = 0; i < MAX_CAMPUSES; i++) {
                    if (connected[i].sock != -1) {
                        char tbuf[64];
                        struct tm tm;
                        localtime_r(&connected[i].last_heartbeat, &tm);
                        strftime(tbuf, sizeof(tbuf), "%H:%M:%S", &tm);
                        printf("- %s (last heartbeat: %s)\n", connected[i].campus, tbuf);
                        count++;
                    }
                }
                pthread_mutex_unlock(&conn_mtx);
                if (count == 0) {
                    printf("No campuses connected.\n");
                }
                break;
            }
            case 2: {
                printf("Enter announcement: ");
                fflush(stdout);
                memset(line, 0, sizeof(line));
                if (!fgets(line, sizeof(line), stdin)) break;
                size_t len = strlen(line);
                if (len > 0 && line[len - 1] == '\n') line[len - 1] = 0;
                if (strlen(line) == 0) continue;
                if (sendto(udp_sock, line, strlen(line), 0, (struct sockaddr*)&baddr, sizeof(baddr)) < 0) {
                    perror("admin sendto");
                } else {
                    char tbuf[32]; time_prefix(tbuf, sizeof(tbuf));
                    printf(CLR_YELLOW "%s [ADMIN] Broadcast sent: " CLR_RESET "%s\n", tbuf, line);
                }
                break;
            }
            case 3: {
                printf("Exiting admin console and shutting down server.\n");
                close(udp_sock);
                exit(0);
                break;
            }
            default:
                printf("Invalid choice.\n");
                break;
        }
    }
    close(udp_sock);
    pthread_exit(NULL);
}
/* Thread to handle a connected client on TCP */
void *client_thread(void *arg) {
    int client_sock = *((int*)arg);
    free(arg);
    char buf[BUF_SIZE];
    // receive auth: format "Campus:Password"
    memset(buf,0,sizeof(buf));
    ssize_t n = recv(client_sock, buf, sizeof(buf)-1, 0);
    if (n <= 0) { close(client_sock); pthread_exit(NULL); }
    buf[n]=0;
    char campus[NAME_LEN]; char pass[64];
    memset(campus,0,sizeof(campus)); memset(pass,0,sizeof(pass));
    char *p = strchr(buf, ':');
    if (!p) { send(client_sock, "AUTH_FAILED", 11, 0); close(client_sock); pthread_exit(NULL); }
    *p = 0;
    strncpy(campus, buf, NAME_LEN-1);
    strncpy(pass, p+1, sizeof(pass)-1);
    const char *expected = find_password(campus);
    if (!expected || strcmp(expected, pass) != 0) {
        send(client_sock, "AUTH_FAILED", 11, 0);
        close(client_sock);
        char tbuf[32]; time_prefix(tbuf, sizeof(tbuf));
        printf(CLR_RED "%s [!] AUTH FAIL   " CLR_RESET "for %s\n" CLR_RESET, tbuf, campus);
        fflush(stdout);
        pthread_exit(NULL);
    }
    // register
    register_connection(campus, client_sock);
    send(client_sock, "AUTH_OK", 7, 0);
    {
        char tbuf[32]; time_prefix(tbuf, sizeof(tbuf));
        printf(CLR_GREEN "%s [+] CONNECT   " CLR_RESET "Campus %s authenticated successfully\n", tbuf, campus);
        fflush(stdout);
    }
    while (1) {
        memset(buf,0,sizeof(buf));
        n = recv(client_sock, buf, sizeof(buf)-1, 0);
        if (n <= 0) {
            char tbuf[32]; time_prefix(tbuf, sizeof(tbuf));
            printf(CLR_RED "%s [-] DISCONNECT   " CLR_RESET "%s disconnected (recv <= 0)\n", tbuf, campus);
            unregister_connection(campus);
            close(client_sock);
            fflush(stdout);
            pthread_exit(NULL);
        }
        buf[n]=0;
        {
            char tbuf[32]; time_prefix(tbuf, sizeof(tbuf));
            printf(CLR_MAGENTA "%s [ROUTING] Received: " CLR_RESET "%s\n", tbuf, buf);
            fflush(stdout);
        }
        // parse message: "send <TargetCampus> <Department> <message...>"
        char *saveptr = NULL;
        char *cmd = strtok_r(buf, " ", &saveptr);
        if (!cmd) continue;
        if (strcmp(cmd, "send") == 0) {
            char *target = strtok_r(NULL, " ", &saveptr);
            char *dept = strtok_r(NULL, " ", &saveptr);
            char *message = strtok_r(NULL, "", &saveptr); // rest of line
            if (!target || !dept || !message) continue;
            int tsock = find_socket_for(target);
            if (tsock != -1) {
                char out[BUF_SIZE];
                snprintf(out, sizeof(out), "FROM %s (%s): %s", campus, dept, message);
                if (send(tsock, out, strlen(out), 0) < 0) {
                    perror("forward send");
                } else {
                    char tbuf[32]; time_prefix(tbuf, sizeof(tbuf));
                    printf(CLR_MAGENTA "%s [ROUTING] " CLR_RESET "Routed message from %s to %s\n", tbuf, campus, target);
                    fflush(stdout);
                }
            } else {
                char tbuf[32]; time_prefix(tbuf, sizeof(tbuf));
                printf(CLR_RED "%s [ROUTING] " CLR_RESET "Target campus '%s' not connected. Dropping.\n", tbuf, target);
                fflush(stdout);
            }
        }
    }
    pthread_exit(NULL);
}
int main() {
    /* init connected array */
    for (int i=0;i<MAX_CAMPUSES;i++) {
        connected[i].sock = -1;
        connected[i].campus[0] = 0;
        connected[i].last_heartbeat = 0;
    }
    printf(CLR_YELLOW
        "ADMIN CONSOLE\n"
        "--------------------\n"
        CLR_RESET);
    pthread_t udp_thread, admin_thread;
    if (pthread_create(&udp_thread, NULL, udp_listener, NULL) != 0) { perror("pthread udp"); exit(1); }
    if (pthread_create(&admin_thread, NULL, admin_console, NULL) != 0) { perror("pthread admin"); exit(1); }
    pthread_detach(udp_thread);
    pthread_detach(admin_thread);
    /* TCP listening socket */
    int server_sock = socket(AF_INET, SOCK_STREAM, 0);
    if (server_sock < 0) { perror("socket"); exit(1); }
    struct sockaddr_in serv_addr;
    memset(&serv_addr,0,sizeof(serv_addr));
    serv_addr.sin_family = AF_INET;
    serv_addr.sin_port = htons(TCP_PORT);
    serv_addr.sin_addr.s_addr = INADDR_ANY;
    int opt = 1;
    setsockopt(server_sock, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    if (bind(server_sock, (struct sockaddr*)&serv_addr, sizeof(serv_addr)) < 0) { perror("bind"); close(server_sock); exit(1); }
    if (listen(server_sock, 10) < 0) { perror("listen"); close(server_sock); exit(1); }
    printf(CLR_BLUE "[TCP] Listening on port %d\n" CLR_RESET, TCP_PORT);
    fflush(stdout);
    while (1) {
        int *client_sock = malloc(sizeof(int));
        if (!client_sock) { perror("malloc"); continue; }
        struct sockaddr_in client_addr;
        socklen_t clen = sizeof(client_addr);
        *client_sock = accept(server_sock, (struct sockaddr*)&client_addr, &clen);
        if (*client_sock < 0) {
            perror("accept");
            free(client_sock);
            continue;
        }
        char ip[INET_ADDRSTRLEN];
        inet_ntop(AF_INET, &client_addr.sin_addr, ip, sizeof(ip));
        char tbuf[32]; time_prefix(tbuf, sizeof(tbuf));
        printf(CLR_BLUE "%s [!] INFO   Connection attempt from %s\n" CLR_RESET, tbuf, ip);
        fflush(stdout);
        pthread_t t;
        if (pthread_create(&t, NULL, client_thread, client_sock) != 0) {
            perror("pthread create");
            close(*client_sock);
            free(client_sock);
            continue;
        }
        pthread_detach(t);
    }
    close(server_sock);
    return 0;
}
