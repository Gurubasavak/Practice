num=10
a,b=0,1
for _ in range(num):
    print(a,end=" ")
    a,b=b,a+b

##by function
print()
def fib(n):
    a,b=0,1
    for _ in range(n):
        print(a,end=" ")
        a,b=b,a+b
fib(10)
print()


print("####recrusive Method######")
def fib(n):
    if n<=1:
        return n
    return fib(n-1)+fib(n-2)

for i in range(10):
    print(fib(i),end=" ")