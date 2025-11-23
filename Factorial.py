
num=int(input("Enter a number : "))
factorial=1
if num <0:
    print("factroial does nit exist for negitive numbers")
elif num==0:
    print("factorial of 0 is 1")
else:
    for i in range(1,num+1):
        factorial*=i
print(f"factorial of {num} is {factorial}")



n=5
fact=1
for i in range(1,n+1):
    fact*=i
print(f"factorial of {n} is {fact}")