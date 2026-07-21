lst = [1,2,3]
iterator = iter(lst) # вызывает obj.__iter__()

print(next(iterator)) # 1, вызывает iter.__next__
print(next(iterator)) # 2
print(next(iterator)) # 3
# print(next(iterator)) # error StopIteration


# Собственный класс итератора 
class CoundDown:
    def __init__(self, start):
        self.current = start

    def __iter__(self): # возвращает этот же объект, если есть этот метод, то объект ИТЕРИРУЕМЫЙ (можно использовать в for)
        return self
    
    def __next__(self): # возвращает следующий элемент или выбрасывает error Stop Iteration, 
        if self.current < 0:
            print("self.current:", self.current)
            raise StopIteration
        value = self.current
        self.current = self.current - 1 
        return value
        
iterator = CoundDown(2)
print(next(iterator))
print(next(iterator))
print(next(iterator))

