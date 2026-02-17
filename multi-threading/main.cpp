#include <iostream>
#include <mpi.h>

#include "functions.h" 

int main() {
    MPI_Init(NULL, NULL);

    int n = 0, rank = 0;
    MPI_Comm_size(MPI_COMM_WORLD, &n);
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);

    const int left = mod(rank - 1, n);
    const int right = mod(rank + 1, n);

#ifdef FIRST_TASK
    int i = 0, j = 0;
    if (rank == 0) {
        std::cout << "Enter i, j:\n";
        std::cin >> i >> j;
        if (i < 0 || i >= n || j < 0 || j >= n) {
            std::cerr << "Error: require 0 <= i,j < n\n";
            MPI_Abort(MPI_COMM_WORLD, 1);
        }
    }
    MPI_Bcast(&i, 1, MPI_INT, 0, MPI_COMM_WORLD);
    MPI_Bcast(&j, 1, MPI_INT, 0, MPI_COMM_WORLD);

    send_ring_shortest(i, j, 100, 1, rank, n, left, right, PacketType::HopMsg);
    MPI_Barrier(MPI_COMM_WORLD);

    send_ring_shortest(j, i, 200, 2, rank, n, left, right, PacketType::HopMsg);
    MPI_Barrier(MPI_COMM_WORLD);
#endif // FIRST_TASK

#ifdef SECOND_TASK
    int src = 0;
    if (rank == 0) {
        std::cout << "Enter source rank (src):\n";
        std::cin >> src;
        if (src < 0 || src >= n) {
            std::cerr << "Error: require 0 <= src < n\n";
            MPI_Abort(MPI_COMM_WORLD, 1);
        }
    }
    MPI_Bcast(&src, 1, MPI_INT, 0, MPI_COMM_WORLD);

    for (int dest = 0; dest < n; ++dest) {
        if (dest == src) {
            continue;
        }
        int val = 0;

        // отправка в src
        if (rank == 0) {
            std::cout << "Enter data for rank " << dest << ":\n";
            std::cin >> val;
            if (src != 0) {
                MPI_Send(&val, 1, MPI_INT, src, 900 + dest, MPI_COMM_WORLD);
            }
        }

        // получаем в src
        if (rank == src && src != 0) {
            MPI_Recv(&val, 1, MPI_INT, 0, 900 + dest, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
        }

        // отправляем по одному, по кратчайшему пути
        send_ring_shortest(src, dest, val, 200 + dest, rank, n, left, right, PacketType::HopPacket);
    }

    MPI_Barrier(MPI_COMM_WORLD);
#endif // SECOND_TASK

    MPI_Finalize();
    return 0;
}
