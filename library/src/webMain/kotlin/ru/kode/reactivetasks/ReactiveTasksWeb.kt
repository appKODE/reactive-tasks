package ru.kode.reactivetasks

actual fun <K, V> createConcurrentMutableMap(): MutableMap<K, V> {
    return LockedMap()
}

actual fun <T> createConcurrentMutableList(): MutableList<T> {
    return CopyOnWriteList()
}
