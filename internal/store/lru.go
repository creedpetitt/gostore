package store

import "container/list"

type lru struct {
	capacity int
	ll       *list.List
	index    map[string]*list.Element
}

func newLRU(capacity int) *lru {
	return &lru{
		capacity: capacity,
		ll:       list.New(),
		index:    make(map[string]*list.Element, capacity),
	}
}

func (l *lru) touch(key string) {
	if l == nil {
		return
	}
	if elem, ok := l.index[key]; ok {
		l.ll.MoveToFront(elem)
	}
}

func (l *lru) add(key string) (evictedKey string, evicted bool) {
	if l == nil {
		return "", false
	}
	if elem, ok := l.index[key]; ok {
		l.ll.MoveToFront(elem)
		return "", false
	}

	elem := l.ll.PushFront(key)
	l.index[key] = elem

	if l.capacity > 0 && l.ll.Len() > l.capacity {
		victim := l.ll.Back()
		if victim != nil {
			l.ll.Remove(victim)
			evictedKey = victim.Value.(string)
			delete(l.index, evictedKey)
			return evictedKey, true
		}
	}

	return "", false
}

func (l *lru) remove(key string) {
	if l == nil {
		return
	}
	if elem, ok := l.index[key]; ok {
		l.ll.Remove(elem)
		delete(l.index, key)
	}
}