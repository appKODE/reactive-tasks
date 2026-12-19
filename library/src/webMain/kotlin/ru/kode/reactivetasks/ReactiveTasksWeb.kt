package ru.kode.reactivetasks

// JS and Wasm run on a single thread, so plain collections are safe.
actual fun <K, V> createConcurrentMutableMap(): MutableMap<K, V> {
    return HashMap()
}

actual fun <T> createConcurrentMutableList(): MutableList<T> {
    return ArrayList()
}
