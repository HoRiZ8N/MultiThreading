#include "functions.h"
#include <iostream>
#include <mpi.h>

int mod(int a, int n) { return (a % n + n) % n; }

void send_ring_shortest(int src, int dst, int value_to_send, int tag, int rank, int n, int left, int right, PacketType type) {
    const int dist_right = mod(dst - src, n);
    const int dist_left = mod(src - dst, n);

    const int dir = (dist_right <= dist_left) ? +1 : -1;
    const int steps = (dist_right <= dist_left) ? dist_right : dist_left;

    const int next = (dir == +1) ? right : left;
    const int prev = (dir == +1) ? left : right;

    if (steps == 0) {
        if (rank == dst) {
            std::cout << "[rank " << rank << "] received (src==dst): value=" << value_to_send << "\n";
        }
        return;
    }

    if (type == PacketType::HopPacket) {
        if (rank == src) {
            HopPacket p{ steps, dst, value_to_send };
            MPI_Send(&p, 3, MPI_INT, next, tag, MPI_COMM_WORLD);
#ifdef DEBUG
            std::cout << "[rank " << rank << "] init send packet(dest=" << p.dest
                << ", value=" << p.value << ") to " << next
                << " hop=" << p.hop << "\n";
#endif
        }

        bool on_path = false;
        for (int k = 1; k <= steps; ++k) {
            const int node = (dir == +1) ? mod(src + k, n) : mod(src - k, n);
            if (node == rank) { on_path = true; break; }
        }
        if (!on_path) return;

        HopPacket p{};
        MPI_Recv(&p, 3, MPI_INT, prev, tag, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
#ifdef DEBUG
        std::cout << "[rank " << rank << "] recv packet(dest=" << p.dest
            << ", value=" << p.value << ") from " << prev
            << " hop=" << p.hop << "\n";
#endif

        p.hop -= 1;

        if (rank == dst && p.hop == 0) {
            std::cout << "[rank " << rank << "] received personal value from src=" << src
                << ": " << p.value << "\n";
        }
        else {
            MPI_Send(&p, 3, MPI_INT, next, tag, MPI_COMM_WORLD);
#ifdef DEBUG
            std::cout << "[rank " << rank << "] forward to " << next
                << " hop=" << p.hop << "\n";
#endif
        }
    } else if (type == PacketType::HopMsg) {
        if (rank == src) {
            HopMsg m{ steps, value_to_send };
            MPI_Send(&m, 2, MPI_INT, next, tag, MPI_COMM_WORLD);
#ifdef DEBUG
            std::cout << "[rank " << rank << "] init send value=" << m.value
                << " to " << next << " hop=" << m.hop << "\n";
#endif
        }

        bool on_path = false;
        for (int k = 1; k <= steps; ++k) {
            const int node = (dir == +1) ? mod(src + k, n) : mod(src - k, n);
            if (node == rank) { on_path = true; break; }
        }
        if (!on_path) return;

        HopMsg m{};
        MPI_Recv(&m, 2, MPI_INT, prev, tag, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
#ifdef DEBUG
        std::cout << "[rank " << rank << "] recv value=" << m.value
            << " from " << prev << " hop=" << m.hop << "\n";
#endif

        m.hop -= 1;

        if (rank == dst && m.hop == 0) {
            std::cout << "[rank " << rank << "] received (src=" << src
                << " -> dst=" << dst << "): value=" << m.value << "\n";
        }
        else {
            MPI_Send(&m, 2, MPI_INT, next, tag, MPI_COMM_WORLD);
#ifdef DEBUG
            std::cout << "[rank " << rank << "] forward value=" << m.value
                << " to " << next << " hop=" << m.hop << "\n";
#endif
        }
    } else {
#ifdef DEBUG
        std::cerr << "[ERROR] Invalid packetType";
#endif // DEBUG
        return;
    } 
}