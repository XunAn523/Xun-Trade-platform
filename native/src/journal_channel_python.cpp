#define PY_SSIZE_T_CLEAN
#include <Python.h>
#include "xuntrade/journal_channel.hpp"

#include <limits>
#include <new>
#include <stdexcept>

namespace {
using xuntrade::JournalChannel;
using xuntrade::JournalOutcome;
constexpr const char* capsule_name = "xuntrade.JournalChannel.v1";
struct Owned {
    PyObject* value;
    ~Owned() { Py_XDECREF(value); }
};
struct AllowThreads {
    PyThreadState* state = PyEval_SaveThread();
    ~AllowThreads() { PyEval_RestoreThread(state); }
};
void translate() noexcept {
    try { throw; }
    catch (const std::bad_alloc&) { PyErr_NoMemory(); }
    catch (const std::invalid_argument& e) { PyErr_SetString(PyExc_ValueError, e.what()); }
    catch (const std::overflow_error& e) { PyErr_SetString(PyExc_OverflowError, e.what()); }
    catch (const std::exception& e) { PyErr_SetString(PyExc_RuntimeError, e.what()); }
    catch (...) { PyErr_SetString(PyExc_RuntimeError, "native journal operation failed"); }
}
bool number(PyObject* object, std::uint64_t& out) {
    if (!PyLong_CheckExact(object)) {
        PyErr_SetString(PyExc_TypeError, "journal integers must be builtin int, excluding bool");
        return false;
    }
    out = PyLong_AsUnsignedLongLong(object);
    return !PyErr_Occurred();
}
JournalChannel* channel(PyObject* capsule) {
    return static_cast<JournalChannel*>(PyCapsule_GetPointer(capsule, capsule_name));
}
void destroy(PyObject* capsule) {
    auto* value = channel(capsule);
    if (value) delete value;
    else PyErr_Clear();
}
PyObject* create(PyObject*, PyObject* args) {
    PyObject *a, *b, *c, *d, *e;
    if (!PyArg_ParseTuple(args, "OOOOO", &a, &b, &c, &d, &e)) return nullptr;
    std::uint64_t inflight, slot, records, bytes, generation;
    if (!number(a, inflight) || !number(b, slot) || !number(c, records) ||
        !number(d, bytes) || !number(e, generation)) return nullptr;
    if (inflight > UINT32_MAX || slot > UINT32_MAX || records > UINT32_MAX) {
        PyErr_SetString(PyExc_ValueError, "journal limits exceed uint32"); return nullptr;
    }
    try {
        auto value = std::make_unique<JournalChannel>(xuntrade::JournalChannelConfig{
            static_cast<std::uint32_t>(inflight), static_cast<std::uint32_t>(slot),
            static_cast<std::uint32_t>(records), bytes, generation});
        auto* capsule = PyCapsule_New(value.get(), capsule_name, destroy);
        if (capsule) value.release();
        return capsule;
    } catch (...) { translate(); return nullptr; }
}

PyObject* submit(PyObject*, PyObject* args) {
    PyObject *capsule, *g, *j, *r, *data;
    if (!PyArg_ParseTuple(args, "OOOOO", &capsule, &g, &j, &r, &data)) return nullptr;
    auto* value = channel(capsule);
    if (!value) return nullptr;
    std::uint64_t generation, journal, records;
    if (!number(g, generation) || !number(j, journal) || !number(r, records)) return nullptr;
    if (records > UINT32_MAX) { PyErr_SetString(PyExc_ValueError, "records exceed uint32"); return nullptr; }
    if (!PyBytes_CheckExact(data)) { PyErr_SetString(PyExc_TypeError, "journal payload must be immutable bytes"); return nullptr; }
    try {
        // Allocate the Python return value BEFORE publication. MemoryError may
        // never hide a successfully published ticket from the caller.
        Owned ticket{PyLong_FromUnsignedLongLong(value->next_ticket(generation))};
        if (!ticket.value) return nullptr;
        auto accepted = value->try_submit(generation, journal, static_cast<std::uint32_t>(records),
            {reinterpret_cast<const std::byte*>(PyBytes_AS_STRING(data)), static_cast<std::size_t>(PyBytes_GET_SIZE(data))});
        if (!accepted) Py_RETURN_NONE;
        auto* result = ticket.value;
        ticket.value = nullptr;
        return result;
    } catch (...) { translate(); return nullptr; }
}

PyObject* receive(JournalChannel& value, std::uint64_t generation) {
    auto request = value.try_receive(generation);
    if (!request) Py_RETURN_NONE;
    Owned payload{PyBytes_FromStringAndSize(reinterpret_cast<const char*>(request->payload.data()),
                                          static_cast<Py_ssize_t>(request->payload.size()))};
    auto* result = payload.value ? Py_BuildValue("(KKKIO)",
        static_cast<unsigned long long>(request->ticket), static_cast<unsigned long long>(request->generation),
        static_cast<unsigned long long>(request->journal), request->records, payload.value) : nullptr;
    if (!result) {
        // No sink has run. Settle this ownership even when Python allocation fails.
        if (!value.complete(generation, request->ticket, JournalOutcome::not_written))
            throw std::logic_error("completion capacity invariant violated after allocation failure");
    }
    return result;
}

PyObject* command(PyObject*, PyObject* args) {
    PyObject *capsule, *op, *g, *a, *b, *c, *d;
    if (!PyArg_ParseTuple(args, "OOOOOOO", &capsule, &op, &g, &a, &b, &c, &d)) return nullptr;
    auto* value = channel(capsule);
    if (!value) return nullptr;
    std::uint64_t operation, generation, first, second, third, fourth;
    if (!number(op, operation) || !number(g, generation) || !number(a, first) ||
        !number(b, second) || !number(c, third) || !number(d, fourth)) return nullptr;
    try {
        switch (operation) {
        case 0: value->bind_writer(generation); Py_RETURN_NONE;
        case 1: return receive(*value, generation);
        case 2:
            if (second > 2) throw std::invalid_argument("unknown journal outcome");
            return PyBool_FromLong(value->complete(generation, first, static_cast<JournalOutcome>(second), third, fourth));
        case 3: {
            auto result = value->peek_completion(generation);
            if (!result) Py_RETURN_NONE;
            return Py_BuildValue("(KKKKKi)", static_cast<unsigned long long>(result->ticket),
                static_cast<unsigned long long>(result->generation), static_cast<unsigned long long>(result->journal),
                static_cast<unsigned long long>(result->first_lsn), static_cast<unsigned long long>(result->last_lsn),
                static_cast<int>(result->outcome));
        }
        case 4: value->acknowledge(generation, first); Py_RETURN_NONE;
        case 5: case 6: {
            if (first > 60000) throw std::invalid_argument("wait exceeds 60000 milliseconds");
            bool result;
            {
                AllowThreads unlocked;
                const auto timeout = std::chrono::milliseconds(first);
                result = operation == 5 ? value->wait_request(generation, timeout) : value->wait_completion(generation, timeout);
            }
            return PyBool_FromLong(result);
        }
        case 7: value->request_close(generation); Py_RETURN_NONE;
        case 8: return PyBool_FromLong(value->finalize_close(generation));
        case 9: {
            const auto s = value->stats(generation);
            return Py_BuildValue("{s:I,s:I,s:K,s:I,s:I,s:I,s:I,s:I,s:I,s:K,s:K,s:O,s:O,s:O}",
                "inflight", s.inflight, "records", s.records, "bytes", static_cast<unsigned long long>(s.bytes),
                "preparing", s.preparing, "queued", s.queued, "writing", s.writing, "completed", s.completed,
                "peak_inflight", s.peak_inflight, "peak_records", s.peak_records, "peak_bytes", static_cast<unsigned long long>(s.peak_bytes),
                "arena_bytes", static_cast<unsigned long long>(s.arena_bytes), "closing", s.closing ? Py_True : Py_False,
                "writer_stopped", s.writer_stopped ? Py_True : Py_False, "closed", s.closed ? Py_True : Py_False);
        }
        case 10: return PyBool_FromLong(value->writer_should_stop(generation));
        case 11: value->stop_writer(generation); Py_RETURN_NONE;
        default: throw std::invalid_argument("unknown journal channel operation");
        }
    } catch (...) { translate(); return nullptr; }
}

PyMethodDef methods[]{
    {"_journal_create", create, METH_VARARGS, "Construct a bounded C++20 journal channel."},
    {"_journal_submit", submit, METH_VARARGS, "Publish an immutable payload; return ticket or None."},
    {"_journal_command", command, METH_VARARGS, "Internal version-one channel operations."},
    {nullptr, nullptr, 0, nullptr}};
}

int xuntrade_register_journal_channel(PyObject* module) { return PyModule_AddFunctions(module, methods); }
