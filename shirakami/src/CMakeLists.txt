if(NOT shirakami_FOUND)
    message(FATAL_ERROR "shirakami was not installed, please configure with -DBUILD_SHIRAKAMI=OFF to skip")
endif()

file(GLOB SOURCES
        "*.cpp"
        )

add_library(shirakami
        ${SOURCES}
        )

set_target_properties(shirakami
        PROPERTIES
                INSTALL_RPATH "\$ORIGIN"
                LIBRARY_OUTPUT_NAME "sharksfin-shirakami"
        )

target_include_directories(shirakami
        PRIVATE .
        )

target_link_libraries(shirakami
        PUBLIC api
        PRIVATE common
        PRIVATE glog::glog
        PRIVATE shirakami-shirakami
        PUBLIC Boost::boost
        PUBLIC ${CMAKE_DL_LIBS}
        )

if(stacktrace_backend STREQUAL "backtrace")
    # NOTE: link by the name, as libbacktrace is in the compiler's implicit link directories (see Findlibbacktrace.cmake)
    target_link_libraries(shirakami
            PUBLIC backtrace
            )
    # NOTE: every module using Boost.Stacktrace in a process must agree on these definitions
    target_compile_definitions(shirakami
            PUBLIC BOOST_STACKTRACE_USE_BACKTRACE
            PUBLIC BOOST_STACKTRACE_BACKTRACE_FORCE_STATIC
            )
endif()

set_compile_options(shirakami)

# To enable pre-processor macro
target_compile_definitions(shirakami PUBLIC -DCC_SILO_VARIANT)

install_custom(shirakami ${export_name})

# for tests
add_library(shirakami-impl INTERFACE)
target_link_libraries(shirakami-impl
        INTERFACE glog::glog
        )
target_include_directories(shirakami-impl
        INTERFACE .
        )
