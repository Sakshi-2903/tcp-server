cmake_minimum_required(VERSION 3.16)
project(tcp_server LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()
set(CMAKE_CXX_FLAGS_RELEASE "-O2 -g -Wall -Wextra")

find_package(Threads REQUIRED)

add_executable(naive_server src/naive_server.cpp)
target_link_libraries(naive_server PRIVATE Threads::Threads)

add_executable(bench_client src/bench_client.cpp)
target_link_libraries(bench_client PRIVATE Threads::Threads)

add_executable(epoll_server src/epoll_server.cpp)
target_link_libraries(epoll_server PRIVATE Threads::Threads)
