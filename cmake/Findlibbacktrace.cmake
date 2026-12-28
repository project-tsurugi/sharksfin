# Copyright 2018-2026 Project Tsurugi.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Finds libbacktrace bundled with the compiler (e.g. GCC's libbacktrace.a and backtrace.h).
#
# This only looks into the compiler's implicit link and include directories,
# so that `-lbacktrace` works without any extra search paths, also in downstream projects.
#
# Result variables:
#   libbacktrace_FOUND - whether or not libbacktrace is available
#   libbacktrace_LIBRARY - the library file (for information only: link it by the name `backtrace`)
#   libbacktrace_INCLUDE_DIR - the directory of backtrace.h (for information only)

find_library(libbacktrace_LIBRARY
    NAMES backtrace
    PATHS ${CMAKE_CXX_IMPLICIT_LINK_DIRECTORIES}
    NO_DEFAULT_PATH)
find_path(libbacktrace_INCLUDE_DIR
    NAMES backtrace.h
    PATHS ${CMAKE_CXX_IMPLICIT_INCLUDE_DIRECTORIES}
    NO_DEFAULT_PATH)

include(FindPackageHandleStandardArgs)
find_package_handle_standard_args(libbacktrace DEFAULT_MSG
    libbacktrace_LIBRARY
    libbacktrace_INCLUDE_DIR)

mark_as_advanced(
    libbacktrace_LIBRARY
    libbacktrace_INCLUDE_DIR)
