JAVAC = javac

SOURCES = $(wildcard code/*.java)
CLASSES = $(SOURCES:.java=.class)

all: $(CLASSES)

code/%.class: code/%.java
	$(JAVAC) -cp code $<

clean:
	rm -f code/*.class