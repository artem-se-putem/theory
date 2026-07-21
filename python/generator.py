# # Если нужны элементы по одному
# # генератор (частный случай итератора) - это просто способ получить итератор, это функция, которая помнит состояние между вызовами

# def func(start): # это функция-генератор
#     # current = start
#     while True:
#         yield start - 1 # возвращается функцию и замораживает функцию на этом месте
#         start -= 1

# f = func(10)
# print(next(f))
# print(next(f))
# print(next(f))

# # Тоже генератор 
# [x+1 for x in [1,2,3]]



# объяснение метода send(), отправляет значения в генератор
def explain_send():
    print("1. Начало")
    x = yield "первый yield"
    print(f"2. Получили: {x}")
    y = yield "второй yield"
    print(f"3. Получили: {y}")
    yield "конец"

gen = explain_send()

print(next(gen))      # 1. Начало
                      # "первый yield" (остановились на yield)

print(gen.send(100))  # 2. Получили: 100
                      # "второй yield"

print(gen.send(200))  # 3. Получили: 200
                      # "конец"