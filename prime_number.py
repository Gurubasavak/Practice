num=int(input("Enter a number :"))

flag=False
if num==1:
    print(f"number{num} is not a prime number")
elif num>1:
    for i in range(2,num):
        if num%i==0:
            print(f"number{num} is a prime number")
    if flag:
        print(f"number{num} is not a prime number")
    else:
        print(f"number {num} is a prime number")
