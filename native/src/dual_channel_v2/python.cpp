#define PY_SSIZE_T_CLEAN
#include <Python.h>
#include "xuntrade/dual_channel_v2/transport.hpp"
#include <stdexcept>

using namespace xuntrade::v2;
namespace {
constexpr const char* capsule_name = "xuntrade.dual_channel_v2.Mapping";
void translate() {
    try { throw; }
    catch (const std::bad_alloc&) { PyErr_NoMemory(); }
    catch (const std::invalid_argument& e) { PyErr_SetString(PyExc_ValueError, e.what()); }
    catch (const std::exception& e) { PyErr_SetString(PyExc_RuntimeError, e.what()); }
}
Mapping* mapping(PyObject* obj) { return static_cast<Mapping*>(PyCapsule_GetPointer(obj, capsule_name)); }
void destroy(PyObject* obj) { delete mapping(obj); }
PyObject* open_mapping(PyObject*, PyObject* args) {
    const char* name; int create, lock; PyObject* config;
    if (!PyArg_ParseTuple(args, "spOp", &name, &create, &config, &lock)) return nullptr;
    if (!PyTuple_CheckExact(config) || PyTuple_GET_SIZE(config) != 10) {
        PyErr_SetString(PyExc_ValueError, "expected 10 integer settings"); return nullptr;
    }
    std::uint64_t n[10];
    for (int i = 0; i < 10; ++i) {
        auto* obj = PyTuple_GET_ITEM(config, i);
        if (!PyLong_CheckExact(obj)) { PyErr_SetString(PyExc_ValueError, "builtin integer required"); return nullptr; }
        n[i] = PyLong_AsUnsignedLongLong(obj); if (PyErr_Occurred()) return nullptr;
        if (i >= 3 && i < 9 && n[i] > UINT32_MAX) { PyErr_SetString(PyExc_ValueError, "settings overflow"); return nullptr; }
    }
    Settings c{n[0], n[1], n[2], static_cast<std::uint32_t>(n[3]), static_cast<std::uint32_t>(n[4]),
        static_cast<std::uint32_t>(n[5]), static_cast<std::uint32_t>(n[6]), static_cast<std::uint32_t>(n[7]),
        static_cast<std::uint32_t>(n[8]), n[9]};
    try {
        auto m = std::make_unique<Mapping>(name, create != 0, c, lock != 0);
        auto* result = PyCapsule_New(m.get(), capsule_name, destroy);
        if (result) m.release(); return result;
    } catch (...) { translate(); return nullptr; }
}
bool parse_event(PyObject* obj, Event& event) {
    if (!PyBytes_CheckExact(obj) || PyBytes_GET_SIZE(obj) != frame_size) {
        PyErr_SetString(PyExc_ValueError, "expected immutable v2 frame"); return false;
    }
    Frame frame; std::memcpy(frame.data(), PyBytes_AS_STRING(obj), frame_size);
    if (!decode(frame, event)) { PyErr_SetString(PyExc_ValueError, "invalid v2 frame"); return false; }
    return true;
}
PyObject* roundtrip(PyObject*, PyObject* obj) {
    Event event; if (!parse_event(obj, event)) return nullptr;
    auto frame = encode(event);
    return PyBytes_FromStringAndSize(reinterpret_cast<const char*>(frame.data()), frame.size());
}
PyObject* push(PyObject*, PyObject* args) {
    PyObject *obj, *data; unsigned id;
    if (!PyArg_ParseTuple(args, "OIO", &obj, &id, &data)) return nullptr;
    auto* m = mapping(obj); if (!m) return nullptr;
    Event e; if (!parse_event(data, e)) return nullptr;
    try {
        auto ring = m->ring(id);
        bool ok = id == callbacks ? ring.push_multi(e) : ring.push(e);
        if (!ok && id == callbacks) m->header().fault.value.fetch_or(callback_gap, relaxed);
        return PyBool_FromLong(ok);
    } catch (...) { translate(); return nullptr; }
}
PyObject* take(PyObject*, PyObject* args) {
    PyObject* obj; unsigned id;
    if (!PyArg_ParseTuple(args, "OI", &obj, &id)) return nullptr;
    auto* m = mapping(obj); if (!m) return nullptr;
    try {
        auto ring = m->ring(id);
        const auto* e = id == callbacks ? ring.front_multi() : ring.front();
        if (!e) Py_RETURN_NONE;
        auto frame = encode(*e);
        auto* result = PyBytes_FromStringAndSize(reinterpret_cast<const char*>(frame.data()), frame.size());
        if (result) { if (id == callbacks) ring.pop_multi(); else ring.pop(); }
        return result;
    } catch (...) { translate(); return nullptr; }
}
PyObject* info(PyObject*, PyObject* obj) {
    auto* m = mapping(obj); if (!m) return nullptr;
    auto& h = m->header();
    return Py_BuildValue("{s:K,s:K,s:O,s:K,s:K,s:K,s:K,s:K,s:K,s:K,s:K,s:K,s:K}",
        "address", static_cast<unsigned long long>(m->address()),
        "bytes", static_cast<unsigned long long>(m->bytes()), "locked", m->locked() ? Py_True : Py_False,
        "published_seq", h.published.value.load(acquire), "captured_seq", h.captured.value.load(acquire),
        "durable_seq", h.durable.value.load(acquire), "oms_applied_seq", h.oms_applied.value.load(acquire),
        "fault", h.fault.value.load(acquire), "sdk_calls", h.sdk_calls.value.load(acquire),
        "held", h.held.value.load(acquire), "ready", h.ready.value.load(acquire),
        "oms_gap", h.oms_gap.value.load(acquire), "congested", h.congested.value.load(acquire));
}
PyObject* claim(PyObject*, PyObject* args) {
    PyObject* obj; unsigned role; unsigned long long token;
    if (!PyArg_ParseTuple(args, "OIK", &obj, &role, &token)) return nullptr;
    auto* m = mapping(obj); if (!m) return nullptr;
    try { m->claim(role, token); Py_RETURN_NONE; } catch (...) { translate(); return nullptr; }
}
PyObject* unclaim(PyObject*, PyObject* args) {
    PyObject* obj; unsigned role; unsigned long long token;
    if (!PyArg_ParseTuple(args, "OIK", &obj, &role, &token)) return nullptr;
    auto* m = mapping(obj); if (!m) return nullptr;
    m->unclaim(role, token); Py_RETURN_NONE;
}
PyMethodDef methods[] = {
    {"open", open_mapping, METH_VARARGS, nullptr}, {"roundtrip", roundtrip, METH_O, nullptr},
    {"push", push, METH_VARARGS, nullptr}, {"take", take, METH_VARARGS, nullptr},
    {"info", info, METH_O, nullptr}, {"claim", claim, METH_VARARGS, nullptr},
    {"unclaim", unclaim, METH_VARARGS, nullptr}, {nullptr, nullptr, 0, nullptr}
};
PyModuleDef module = {PyModuleDef_HEAD_INIT, "_dual_v2", "C++20 dual-channel v2", -1, methods};
}
PyMODINIT_FUNC PyInit__dual_v2() { return PyModule_Create(&module); }
