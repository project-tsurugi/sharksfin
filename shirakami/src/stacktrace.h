#pragma once

// file originally created in  takatori::util

#if defined(BOOST_STACKTRACE_USE_BACKTRACE) \
        && !defined(DBOOST_STACKTRACE_BACKTRACE_INCLUDE_FILE) \
        && !__has_include(<backtrace.h>)

// NOTE: clang-tidy cannot detect <backtrace.h>
#undef BOOST_STACKTRACE_USE_BACKTRACE

#endif

// NOTE: stacktrace.hpp of older Boost (e.g. 1.74) does not include the definitions in frame.hpp
#include <boost/stacktrace/frame.hpp>
#include <boost/stacktrace/stacktrace.hpp>
